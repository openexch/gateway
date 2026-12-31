// The record file of the users (UserRecordFile.h) against a reader of its own: what a commit promises, what a failed
// disk leaves, and which files find() takes.
#include <cerrno>
#include <cstdio>
#include <cstdlib>
#include <string>

#include <openssl/pem.h>
#include <sys/stat.h>

#include "Check.h"
#include "RecordReader.h"
#include "gateway/common/UserRecordFile.h"

using namespace openexchange::gateway;
using gwtest::readRecords;
using gwtest::ReaderKey;
using gwtest::TempDir;
using Kind = UserRecordFile::Kind;
using Commit = UserRecordFile::Commit;

namespace {

std::shared_ptr<const RecordSeal> sealFor(const ReaderKey &k)
{
    std::string error;
    auto s = RecordSeal::parse(k.base64, error);
    CHECK_MSG(nullptr != s, error);
    return s;
}

std::string text(const UserRecordFile &f, int user)
{
    return "{\"file\":\"" + f.id() + "\",\"record\":\"" + std::to_string(f.next()) + "\",\"userId\":\"" +
        std::to_string(user) + "\"}";
}

// Goes on with the newest file, or makes one.
bool open(UserRecordFile &f, std::int64_t genesisId, std::string &error)
{
    return f.find(genesisId, error) && (f.isOpen() || f.create(genesisId, error));
}

void write(UserRecordFile &f, int user)
{
    std::string error;
    CHECK(f.add(Kind::USER, text(f, user)));
    CHECK_MSG(Commit::OK == f.commit(error), error);
}

}

TEST(record_seal_takes_only_a_p256_certificate)
{
    std::string error;
    CHECK(nullptr == RecordSeal::parse("", error) && "is not base64" == error);
    CHECK(nullptr == RecordSeal::parse("not base64!!", error) && "is not base64" == error);
    CHECK(nullptr == RecordSeal::parse("AAAA", error) && "is not the DER form of one certificate" == error);
    CHECK(nullptr == RecordSeal::parse(ReaderKey("P-384").base64, error) && "has a key that is not on P-256" == error);
    CHECK(nullptr == RecordSeal::parse(ReaderKey("RSA").base64, error) && "has a key that is not on P-256" == error);
    CHECK(64 == sealFor(ReaderKey())->keyId().size());
}

TEST(record_file_is_read_back_and_goes_on)
{
    TempDir dir;
    ReaderKey key;
    std::string error;
    std::string id;
    {
        UserRecordFile f(dir.path, sealFor(key));
        CHECK_MSG(open(f, 7, error), error);
        id = f.id();
        write(f, 1);
        CHECK(f.add(Kind::USER, text(f, 2)) && f.add(Kind::DAY, text(f, 0)));
        CHECK(Commit::OK == f.commit(error));
        CHECK(3 == f.records());
    }
    UserRecordFile f(dir.path, sealFor(key));
    CHECK_MSG(open(f, 7, error) && error.empty(), error);
    CHECK(id == f.id() && 3 == f.records());
    write(f, 3);
    CHECK(1 == dir.files().size());
    struct stat st{};
    CHECK(0 == ::stat(dir.files()[0].c_str(), &st) && 0600 == (st.st_mode & 0777));
    const auto r = readRecords(dir.files()[0], key);
    CHECK_MSG(r.problem.empty(), r.problem);
    CHECK(5 == r.records.size() && "7" == r.records[0].str("genesisId") && "3" == r.records[4].str("userId"));
    CHECK('D' == r.records[3].kind);
    // nothing of a user is readable without the key
    CHECK(std::string::npos == gwtest::readFile(dir.files()[0]).find("userId"));
    CHECK(!readRecords(dir.files()[0], ReaderKey()).problem.empty());
}

TEST(record_file_per_genesis_and_key)
{
    TempDir dir;
    ReaderKey key;
    ReaderKey other;
    std::string error;
    std::string first;
    {
        UserRecordFile f(dir.path, sealFor(key));
        CHECK(open(f, 7, error));
        first = f.id();
    }
    {
        UserRecordFile f(dir.path, sealFor(key));
        CHECK(open(f, 8, error));
        CHECK_MSG(first != f.id(), "the file of another genesis was taken");
    }
    {
        UserRecordFile f(dir.path, sealFor(other));
        CHECK(open(f, 7, error));
        CHECK_MSG(first != f.id(), "the file of another key was taken");
    }
    // the file of the key before is older than another one of this genesis: nobody goes back to it
    UserRecordFile f(dir.path, sealFor(key));
    CHECK(open(f, 7, error) && first != f.id());
    CHECK(4 == dir.files().size());
    UserRecordFile back(dir.path, sealFor(key));
    CHECK(back.find(8, error) && back.isOpen());
}

// Whose users count before a new file is made: back to the newest file that had every user.
TEST(record_file_names_the_files_before_it)
{
    TempDir dir;
    ReaderKey keys[4];
    std::string error;
    std::string ids[3];
    for (int i = 0; i < 3; ++i)
    {
        UserRecordFile f(dir.path, sealFor(keys[i]));
        CHECK(open(f, 7, error));
        ids[i] = f.id();
        write(f, 1);
        write(f, 2);
        if (1 == i)
        {
            CHECK(f.add(Kind::DAY, text(f, 0)) && Commit::OK == f.commit(error));
            CHECK_MSG(f.earlier().empty(), "a file with every user still names those before it");
        }
    }
    UserRecordFile f(dir.path, sealFor(keys[3]));
    CHECK(f.find(7, error) && !f.isOpen() && f.found());
    CHECK_MSG(3 == dir.files().size(), "a file was made before it was asked for");
    CHECK(2 == f.earlier().size() && ids[2] == f.earlier()[0].id && 2 == f.earlier()[0].users && ids[1] == f.earlier()[1].id);
    CHECK(!f.changed());
    CHECK(f.create(7, error) && f.isOpen() && 2 == f.earlier().size() && !f.changed());
    CHECK(0 == ::unlink(dir.files()[0].c_str()) && f.changed());
    // another genesis has its own users
    UserRecordFile next(dir.path, sealFor(keys[3]));
    CHECK(next.find(8, error) && !next.isOpen() && next.earlier().empty());
}

TEST(record_file_cuts_what_was_not_committed)
{
    TempDir dir;
    ReaderKey key;
    std::string error;
    std::string whole;
    {
        UserRecordFile f(dir.path, sealFor(key));
        CHECK(open(f, 7, error));
        write(f, 1);
    }
    whole = gwtest::readFile(dir.files()[0]);
    for (const std::string &tail : { std::string("x"), std::string(5000, 'x'), whole.substr(16) })
    {
        gwtest::writeFile(dir.files()[0], whole + tail);
        UserRecordFile f(dir.path, sealFor(key));
        CHECK(open(f, 7, error) && 1 == f.records());
        CHECK_MSG(whole == gwtest::readFile(dir.files()[0]), "bytes behind the committed length stayed");
    }
    CHECK(1 == dir.files().size());
}

TEST(record_file_damaged_is_kept_and_replaced)
{
    ReaderKey key;
    std::string error;
    TempDir dir;
    {
        UserRecordFile f(dir.path, sealFor(key));
        CHECK(open(f, 7, error));
        write(f, 1);
        write(f, 2);
        write(f, 3);
    }
    const std::string path = dir.files()[0];
    const std::string id = path.substr(path.size() - 36, 32);
    const std::string whole = gwtest::readFile(path);
    const auto r = readRecords(path, key);
    // the second user's record cut out, the committed length made to fit
    std::string cut = whole.substr(0, r.records[2].at) + whole.substr(r.records[3].at);
    std::string length;
    for (int i = 0; i < 8; ++i)
    {
        length += static_cast<char>(cut.size() >> (8 * i) & 0xff);
    }
    cut.replace(8, 8, length);
    std::string flipped = whole;
    flipped[r.records[2].at + 60] = static_cast<char>(flipped[r.records[2].at + 60] ^ 1);
    for (const std::string &bad : { cut, flipped, whole.substr(0, whole.size() - 1), std::string(), std::string("OEUS") })
    {
        TempDir d;
        const std::string there = d.path + "/" + std::filesystem::path(path).filename().string();
        gwtest::writeFile(there, bad);
        UserRecordFile f(d.path, sealFor(key));
        error.clear();
        CHECK_MSG(open(f, 7, error), error);
        CHECK_MSG(!error.empty() && 0 == f.records(), "a damaged file went on");
        CHECK(2 == d.files().size() && bad == gwtest::readFile(there));
        CHECK_MSG(1 == f.earlier().size() && id == f.earlier()[0].id && f.earlier()[0].users > 0 && f.earlier()[0].users < 3,
            "the users of a damaged file were forgotten");
    }
}

TEST(record_file_commit_is_all_or_nothing)
{
    TempDir dir;
    ReaderKey key;
    std::string error;
    int failSync = 0; // the sync that fails, counted from here
    bool failWrite = false;
    bool failCut = false;
    auto io = UserRecordFile::systemIo();
    const auto real = io;
    io.sync = [&](int fd) {
        if (failSync > 0 && 0 == --failSync)
        {
            errno = EIO;
            return false;
        }
        return real.sync(fd);
    };
    int lengths = 0; // how often the committed length was written
    io.write = [&](int fd, const std::string &b, std::uint64_t at) {
        lengths += 8 == at ? 1 : 0;
        if (failWrite && at > 8)
        {
            real.write(fd, b.substr(0, b.size() / 2), at);
            errno = ENOSPC;
            return false;
        }
        return real.write(fd, b, at);
    };
    io.cut = [&](int fd, std::uint64_t n) { return !failCut && real.cut(fd, n); };
    UserRecordFile f(dir.path, sealFor(key), io);
    CHECK(open(f, 7, error));
    write(f, 1);
    const std::string before = gwtest::readFile(dir.files()[0]);
    const auto fails = [&](Commit want, const char *cause) {
        CHECK(f.add(Kind::USER, text(f, 2)));
        const Commit c = f.commit(error);
        CHECK_MSG(want == c, "a record that is not on the disk was confirmed");
        CHECK_MSG(std::string::npos != error.find(cause), error);
    };
    failWrite = true;
    fails(Commit::REVERTED, "No space left on device");
    failWrite = false;
    CHECK(before == gwtest::readFile(dir.files()[0]) && 1 == f.records());
    for (const int nth : { 1, 2 }) // the record's sync, the committed length's
    {
        failSync = nth;
        fails(Commit::REVERTED, "Input/output error");
        CHECK(before == gwtest::readFile(dir.files()[0]) && f.isOpen());
    }
    write(f, 3);
    failWrite = failCut = true;
    fails(Commit::BROKEN, "No space left on device");
    CHECK(!f.isOpen());
    failWrite = failCut = false;
    lengths = 0;
    CHECK(open(f, 7, error) && 2 == f.records());
    CHECK_MSG(1 == lengths, "find() trusted a committed length a failed sync may have kept from the disk");
    write(f, 4);
    const auto r = readRecords(dir.files()[0], key);
    CHECK_MSG(r.problem.empty() && 4 == r.records.size() && "4" == r.records[3].str("userId"), r.problem);
}

// The command docs/user-record.md names opens a record.
TEST(record_opens_with_the_openssl_tool)
{
    if (0 != std::system("openssl version >/dev/null 2>&1"))
    {
        std::puts("  no openssl tool: skipped");
        return;
    }
    TempDir dir;
    ReaderKey key;
    std::FILE *pem = std::fopen((dir.path + "/reader.key").c_str(), "w");
    CHECK(1 == PEM_write_PrivateKey(pem, key.key, nullptr, nullptr, 0, nullptr, nullptr));
    std::fclose(pem);
    pem = std::fopen((dir.path + "/reader.pem").c_str(), "w");
    CHECK(1 == PEM_write_X509(pem, key.certificate));
    std::fclose(pem);
    const std::string text = "{\"username\":\"alice\"}";
    const std::string sealed = sealFor(key)->seal(text);
    gwtest::writeFile(dir.path + "/one.der", sealed);
    const auto open = [&](const std::string &with) {
        return std::system(("cd " + dir.path + " && rm -f out && openssl cms -decrypt -inform DER -in one.der -inkey " +
            with + " -recip reader.pem -out out 2>err").c_str());
    };
    CHECK_MSG(0 == open("reader.key"), gwtest::readFile(dir.path + "/err"));
    CHECK(text == gwtest::readFile(dir.path + "/out"));
    // the key derivation is over SHA-256 (dhSinglePass-stdDH-sha256kdf-scheme), and the sealed text is authenticated
    CHECK(std::string::npos != sealed.find(std::string("\x2b\x81\x04\x01\x0b\x01", 6)));
    std::string changed = sealed;
    changed.back() = static_cast<char>(changed.back() ^ 1);
    gwtest::writeFile(dir.path + "/one.der", changed);
    CHECK_MSG(0 != open("reader.key"), "a changed record was opened");
}
