#include "gateway/common/UserRecordFile.h"

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <cstring>
#include <utility>

#include <dirent.h>
#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include <boost/json.hpp>
#include <openssl/bio.h>
#include <openssl/cms.h>
#include <openssl/core_names.h>
#include <openssl/ec.h>
#include <openssl/err.h>
#include <openssl/evp.h>
#include <openssl/x509.h>

#include "gateway/common/Crypto.h"

namespace openexchange { namespace gateway {

namespace {

namespace json = boost::json;

constexpr std::string_view MAGIC = "OEUSERS1";
constexpr std::uint64_t COMMITTED_AT = 8;
constexpr std::uint64_t FRAMES_AT = 16;
constexpr std::size_t FRAME_HEAD = 4 + 1 + 8; // payload length, kind, sequence
constexpr std::size_t FRAME_HASH = 32;
constexpr std::uint32_t PAYLOAD_MAX = 64 * 1024;
constexpr const char *NEW_NAME = ".new";

std::string little(std::uint64_t v, int bytes)
{
    std::string out;
    for (int i = 0; i < bytes; ++i)
    {
        out += static_cast<char>((v >> (8 * i)) & 0xff);
    }
    return out;
}

std::uint64_t unlittle(const char *p, int bytes)
{
    std::uint64_t v = 0;
    for (int i = 0; i < bytes; ++i)
    {
        v |= static_cast<std::uint64_t>(static_cast<unsigned char>(p[i])) << (8 * i);
    }
    return v;
}

std::string because(const char *what)
{
    return std::string(what) + ": " + std::strerror(errno);
}

bool readAt(int fd, char *to, std::size_t n, std::uint64_t at)
{
    while (n > 0)
    {
        const ssize_t got = ::pread(fd, to, n, static_cast<off_t>(at));
        if (got < 0 && EINTR == errno)
        {
            continue;
        }
        if (got <= 0)
        {
            if (0 == got)
            {
                errno = ENODATA;
            }
            return false;
        }
        to += got;
        n -= static_cast<std::size_t>(got);
        at += static_cast<std::uint64_t>(got);
    }
    return true;
}

struct BioFree
{
    void operator()(BIO *b) const noexcept { BIO_free_all(b); }
};
struct CmsFree
{
    void operator()(CMS_ContentInfo *c) const noexcept { CMS_ContentInfo_free(c); }
};

}

std::shared_ptr<const RecordSeal> RecordSeal::parse(const std::string &certificate, std::string &error)
{
    std::string der((certificate.size() / 4) * 3 + 3, '\0');
    const int n = 0 == certificate.size() % 4 && !certificate.empty()
        ? EVP_DecodeBlock(reinterpret_cast<unsigned char *>(der.data()),
              reinterpret_cast<const unsigned char *>(certificate.data()), static_cast<int>(certificate.size()))
        : -1;
    if (n <= 0)
    {
        ERR_clear_error();
        error = "is not base64";
        return nullptr;
    }
    const std::size_t padding = certificate.size() - certificate.find_last_not_of('=') - 1;
    der.resize(static_cast<std::size_t>(n) - std::min<std::size_t>(padding, 2));
    const unsigned char *p = reinterpret_cast<const unsigned char *>(der.data());
    X509 *x = d2i_X509(nullptr, &p, static_cast<long>(der.size()));
    if (nullptr == x || p != reinterpret_cast<const unsigned char *>(der.data()) + der.size())
    {
        X509_free(x);
        ERR_clear_error();
        error = "is not the DER form of one certificate";
        return nullptr;
    }
    std::shared_ptr<RecordSeal> seal(new RecordSeal());
    seal->m_certificate = x;
    char group[32] = {};
    EVP_PKEY *key = X509_get0_pubkey(x);
    if (nullptr == key || !EVP_PKEY_is_a(key, "EC")
        || 1 != EVP_PKEY_get_utf8_string_param(key, OSSL_PKEY_PARAM_GROUP_NAME, group, sizeof(group), nullptr)
        || 0 != std::strcmp(group, SN_X9_62_prime256v1))
    {
        ERR_clear_error();
        error = "has a key that is not on P-256";
        return nullptr;
    }
    seal->m_keyId = crypto::hex(crypto::view(crypto::sha256(der)));
    return seal;
}

RecordSeal::~RecordSeal()
{
    X509_free(static_cast<X509 *>(m_certificate));
}

std::string RecordSeal::seal(const std::string &text) const
{
    std::unique_ptr<BIO, BioFree> in(BIO_new_mem_buf(text.data(), static_cast<int>(text.size())));
    std::unique_ptr<BIO, BioFree> out(BIO_new(BIO_s_mem()));
    std::unique_ptr<CMS_ContentInfo, CmsFree> cms(
        CMS_encrypt(nullptr, in.get(), EVP_aes_256_gcm(), CMS_BINARY | CMS_PARTIAL));
    CMS_RecipientInfo *ri = !cms ? nullptr
        : CMS_add1_recipient_cert(cms.get(), static_cast<X509 *>(m_certificate), CMS_KEY_PARAM);
    EVP_PKEY_CTX *ctx = nullptr == ri ? nullptr : CMS_RecipientInfo_get0_pkey_ctx(ri);
    std::string der;
    if (in && out && nullptr != ctx && EVP_PKEY_CTX_set_ecdh_kdf_md(ctx, EVP_sha256()) > 0
        && 1 == CMS_final(cms.get(), in.get(), nullptr, CMS_BINARY) && 1 == i2d_CMS_bio(out.get(), cms.get()))
    {
        char *data = nullptr;
        const long n = BIO_get_mem_data(out.get(), &data);
        der.assign(data, static_cast<std::size_t>(std::max(0L, n)));
    }
    ERR_clear_error();
    return der;
}

UserRecordFile::Io UserRecordFile::systemIo()
{
    Io io;
    io.reserve = [](int fd, std::uint64_t at, std::uint64_t bytes) {
        // the size stays: only blocks are taken. A file system without it (tmpfs has it) meets a full disk at the write
        return 0 == ::fallocate(fd, FALLOC_FL_KEEP_SIZE, static_cast<off_t>(at), static_cast<off_t>(bytes))
            || EOPNOTSUPP == errno;
    };
    io.write = [](int fd, const std::string &bytes, std::uint64_t at) {
        std::size_t done = 0;
        while (done < bytes.size())
        {
            const ssize_t n = ::pwrite(fd, bytes.data() + done, bytes.size() - done, static_cast<off_t>(at + done));
            if (n < 0 && EINTR == errno)
            {
                continue;
            }
            if (n <= 0)
            {
                return false;
            }
            done += static_cast<std::size_t>(n);
        }
        return true;
    };
    io.sync = [](int fd) { return 0 == ::fsync(fd); };
    io.cut = [](int fd, std::uint64_t length) { return 0 == ::ftruncate(fd, static_cast<off_t>(length)); };
    io.at = [](const char *) {};
    return io;
}

UserRecordFile::UserRecordFile(std::string dir, std::shared_ptr<const RecordSeal> seal, Io io) :
    m_dir(std::move(dir)), m_seal(std::move(seal)), m_io(std::move(io))
{
}

UserRecordFile::~UserRecordFile()
{
    close();
}

void UserRecordFile::close()
{
    if (m_fd >= 0)
    {
        ::close(m_fd);
    }
    m_fd = -1;
    m_id.clear();
    m_committed = 0;
    m_sequence = 0;
    m_users = 0;
    m_chain = {};
    m_found = false;
    m_earlier.clear();
    m_names.clear();
    forget();
}

std::string UserRecordFile::frame(Kind kind, std::uint64_t sequence, const std::string &payload, Hash &chain) const
{
    std::string out = little(payload.size(), 4) + static_cast<char>(kind) + little(sequence, 8) + payload;
    chain = crypto::sha256(std::string(crypto::view(chain)) + out);
    out += crypto::view(chain);
    return out;
}

bool UserRecordFile::writeCommitted(std::uint64_t length)
{
    return m_io.write(m_fd, little(length, 8), COMMITTED_AT) && m_io.sync(m_fd);
}

bool UserRecordFile::scan(int fd, Scan &out, std::string &error)
{
    // ENODATA is the file's fault (it ends too early); any other failure is the disk's
    const auto unread = [&error] {
        const bool shortFile = ENODATA == errno;
        error = because("cannot read the user record");
        return shortFile;
    };
    char head[FRAMES_AT];
    if (!readAt(fd, head, sizeof(head), 0))
    {
        return unread();
    }
    if (0 != std::memcmp(head, MAGIC.data(), MAGIC.size()))
    {
        error = "the user record does not begin as one";
        return true;
    }
    out.committed = unlittle(head + COMMITTED_AT, 8);
    out.whole = true;
    const auto damaged = [&out, &error](const std::string &why) {
        error = out.whole ? why : error; // the first damage is the one to tell
        out.whole = false;
    };
    std::uint64_t at = FRAMES_AT;
    std::string bytes;
    std::string before(FRAME_HASH, '\0'); // the hash bytes of the record before, as they are in the file
    for (bool first = true; first || at < out.committed; first = false)
    {
        const std::string behind = "the user record is damaged behind record " + std::to_string(out.sequence);
        bytes.resize(FRAME_HEAD);
        if (!readAt(fd, bytes.data(), FRAME_HEAD, at))
        {
            out.whole = false;
            return unread();
        }
        const std::uint64_t n = unlittle(bytes.data(), 4);
        if (n > PAYLOAD_MAX || at + FRAME_HEAD + n + FRAME_HASH > out.committed)
        {
            damaged(behind);
            return true; // where the next record begins is not known
        }
        bytes.resize(FRAME_HEAD + n + FRAME_HASH);
        if (!readAt(fd, bytes.data() + FRAME_HEAD, n + FRAME_HASH, at + FRAME_HEAD))
        {
            out.whole = false;
            return unread();
        }
        out.chain = crypto::sha256(before + bytes.substr(0, FRAME_HEAD + n));
        before = bytes.substr(FRAME_HEAD + n);
        at += bytes.size();
        const std::uint64_t is = unlittle(bytes.data() + 5, 8);
#ifndef GW_NC_RECORD_CHAIN
        const bool good = crypto::view(out.chain) == before;
        if (!good || is != (first ? 0 : out.sequence + 1))
        {
            damaged(behind);
        }
        if (!good)
        {
            continue; // not counted; the records behind it speak for themselves
        }
#endif
        out.sequence = is;
        out.users += static_cast<char>(Kind::USER) == bytes[4] ? 1 : 0;
        out.day = out.day || static_cast<char>(Kind::DAY) == bytes[4];
        if (!first)
        {
            continue;
        }
        boost::system::error_code ec;
        const json::value v = json::parse(bytes.substr(FRAME_HEAD, n), ec);
        const auto text = [&v](const char *key) {
            const json::value *f = v.is_object() ? v.as_object().if_contains(key) : nullptr;
            return nullptr != f && f->is_string() ? std::string(f->as_string()) : std::string();
        };
        out.head = !ec && static_cast<char>(Kind::HEAD) == bytes[4] && 32 == text("file").size();
        if (!out.head)
        {
            damaged("the user record's head cannot be read");
            continue;
        }
        out.id = text("file");
        out.genesis = text("genesisId");
        out.key = text("key");
    }
    return true;
}

bool UserRecordFile::list(std::vector<std::string> &names, std::string &error) const
{
    DIR *d = ::opendir(m_dir.c_str());
    if (nullptr == d)
    {
        error = because("cannot read GATEWAY_USER_RECORD_DIR");
        return false;
    }
    for (const dirent *e = ::readdir(d); nullptr != e; e = ::readdir(d))
    {
        const std::string name = e->d_name;
        if (0 == name.rfind("users-", 0) && name.size() > 36 && 0 == name.compare(name.size() - 4, 4, ".rec"))
        {
            names.push_back(name);
        }
    }
    ::closedir(d);
    std::sort(names.rbegin(), names.rend()); // the newest first
    return true;
}

bool UserRecordFile::changed() const
{
    std::vector<std::string> names;
    std::string error;
    return list(names, error) && names != m_names;
}

bool UserRecordFile::inPlace() const
{
    struct stat mine {};
    struct stat there {};
    char length[8];
    return 0 == ::fstat(m_fd, &mine) && 0 == ::lstat(m_path.c_str(), &there) && mine.st_dev == there.st_dev
        && mine.st_ino == there.st_ino && readAt(m_fd, length, sizeof(length), COMMITTED_AT)
        && unlittle(length, 8) == m_committed;
}

void UserRecordFile::setAside()
{
    std::vector<Earlier> earlier = std::move(m_earlier);
    std::vector<std::string> names = std::move(m_names);
    if (m_users > 0)
    {
        earlier.insert(earlier.begin(), Earlier{ m_id, m_users });
    }
    close();
    m_earlier = std::move(earlier);
    m_names = std::move(names);
    m_found = true;
}

bool UserRecordFile::find(std::int64_t genesisId, std::string &error)
{
    close();
    std::vector<std::string> names;
    if (!list(names, error))
    {
        return false;
    }
    std::vector<Earlier> earlier;
    bool newest = true; // of this genesis
    for (const std::string &name : names)
    {
        struct Closing
        {
            int fd;
            ~Closing()
            {
                if (fd >= 0)
                {
                    ::close(fd);
                }
            }
        } file{ ::open((m_dir + "/" + name).c_str(), O_RDWR | O_CLOEXEC | O_NOFOLLOW) };
        if (file.fd < 0)
        {
            error = because("cannot open the user record");
            close();
            return false;
        }
        Scan s;
        std::string why;
        if (!scan(file.fd, s, why))
        {
            error = why;
            close();
            return false;
        }
        bool other = s.head && s.genesis != std::to_string(genesisId);
#ifdef GW_NC_RECORD_GENESIS
        other = false;
#endif
        if (other)
        {
            continue; // another exchange's users
        }
        if (newest && s.whole && s.key == m_seal->keyId())
        {
            // what a stopped process left behind the committed length is nobody's record
#ifndef GW_NC_RECORD_TAIL
            // the length is written again: after a failed sync the kernel may show one that is not on the disk and not
            // write it
            if (!m_io.cut(file.fd, s.committed) || !m_io.write(file.fd, little(s.committed, 8), COMMITTED_AT)
                || !m_io.sync(file.fd))
            {
                error = because("cannot cut the user record to its committed length");
                return false;
            }
#endif
            m_fd = std::exchange(file.fd, -1);
            m_path = m_dir + "/" + name;
            m_id = s.id;
            m_committed = s.committed;
            m_sequence = s.sequence;
            m_users = s.users;
            m_chain = s.chain;
        }
        else if (!s.whole)
        {
            error = newest ? why : error;
            // how many it had cannot be read: at least what is left of it, and never none
            earlier.push_back({ s.head ? s.id : name.substr(name.size() - 36, 32), std::max<std::uint64_t>(1, s.users) });
        }
        else if (s.users > 0)
        {
            earlier.push_back({ s.id, s.users });
        }
        newest = false;
        if (s.day)
        {
            break; // it had every user when that was written, those of the files before it included
        }
    }
    m_earlier = std::move(earlier);
    m_names = std::move(names);
    m_found = true;
    return true;
}

bool UserRecordFile::create(std::int64_t genesisId, std::string &error)
{
    const std::string id = crypto::hex(crypto::randomBytes(16));
    const std::int64_t us = std::chrono::duration_cast<std::chrono::microseconds>(
        std::chrono::system_clock::now().time_since_epoch()).count();
    // always the same name: a full disk leaves one unfinished file, not one a try
    const std::string unfinished = m_dir + "/" + NEW_NAME;
    const int fd = ::open(unfinished.c_str(), O_RDWR | O_CREAT | O_TRUNC | O_CLOEXEC | O_NOFOLLOW, 0600);
    if (fd < 0)
    {
        error = because("cannot make a user record");
        return false;
    }
    Hash chain{};
    const std::string head = frame(Kind::HEAD, 0, json::serialize(json::object{ { "format", 1 }, { "file", id },
        { "genesisId", std::to_string(genesisId) }, { "key", m_seal->keyId() },
        { "createdAtUs", std::to_string(us) } }), chain);
    const std::uint64_t committed = FRAMES_AT + head.size();
    std::string number = std::to_string(us);
    number.insert(0, number.size() < 20 ? 20 - number.size() : 0, '0'); // the names sort by age
    const std::string name = "users-" + number + "-" + id + ".rec";
    const std::string path = m_dir + "/" + name;
    bool ok = m_io.write(fd, std::string(MAGIC) + little(committed, 8) + head, 0) && m_io.sync(fd)
        && 0 == ::rename(unfinished.c_str(), path.c_str());
    if (ok)
    {
        const int dir = ::open(m_dir.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC);
        ok = dir >= 0 && m_io.sync(dir);
        const int kept = errno;
        if (dir >= 0)
        {
            ::close(dir);
        }
        errno = kept;
    }
    if (!ok)
    {
        error = because("cannot write a new user record");
        ::close(fd);
        return false;
    }
    m_fd = fd;
    m_path = path;
    m_id = id;
    m_committed = committed;
    m_sequence = 0;
    m_users = 0;
    m_chain = chain;
    m_names.push_back(name);
    std::sort(m_names.rbegin(), m_names.rend());
    return true;
}

bool UserRecordFile::reserve(std::uint64_t bytes, std::string &error)
{
    if (!m_io.reserve(m_fd, m_committed, bytes))
    {
        error = because("no room for the user record");
        return false;
    }
    return true;
}

bool UserRecordFile::add(Kind kind, const std::string &text)
{
    if (m_kept.empty())
    {
        m_keptSequence = m_sequence;
        m_keptChain = m_chain;
    }
    const std::string sealed = m_seal->seal(text);
    if (sealed.empty() || sealed.size() > PAYLOAD_MAX)
    {
        return false;
    }
    m_kept += frame(kind, ++m_keptSequence, sealed, m_keptChain);
    m_keptUsers += Kind::USER == kind ? 1 : 0;
    m_keptDay = m_keptDay || Kind::DAY == kind;
    return true;
}

UserRecordFile::Commit UserRecordFile::commit(std::string &error)
{
    std::string bytes;
    bytes.swap(m_kept);
    const std::uint64_t users = std::exchange(m_keptUsers, 0);
    const bool day = std::exchange(m_keptDay, false);
    if (bytes.empty())
    {
        return Commit::OK;
    }
    const std::uint64_t end = m_committed + bytes.size();
    bool ok = m_io.write(m_fd, bytes, m_committed);
    if (ok)
    {
        m_io.at("written");
#ifndef GW_NC_RECORD_NO_SYNC
        ok = m_io.sync(m_fd);
#endif
    }
    if (ok)
    {
        m_io.at("synced");
        ok = writeCommitted(end);
    }
    if (ok)
    {
        m_committed = end;
        m_sequence = m_keptSequence;
        m_users += users;
        m_chain = m_keptChain;
        if (day)
        {
            m_earlier.clear(); // this file has every user now
        }
        m_io.at("committed");
        return Commit::OK;
    }
    error = because("cannot write the user record");
    if (writeCommitted(m_committed) && m_io.cut(m_fd, m_committed) && m_io.sync(m_fd))
    {
        return Commit::REVERTED;
    }
    close();
    return Commit::BROKEN;
}

}}
