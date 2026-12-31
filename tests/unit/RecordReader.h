#ifndef GATEWAY_TESTS_RECORD_READER_H
#define GATEWAY_TESTS_RECORD_READER_H

// Reads a user record the way docs/user-record.md describes it, with the reader's key: shares no code with the writer.
#include <algorithm>
#include <cstdint>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <string>
#include <vector>

#include <boost/json.hpp>
#include <openssl/bio.h>
#include <openssl/cms.h>
#include <openssl/evp.h>
#include <openssl/sha.h>
#include <openssl/x509.h>

namespace gwtest {

struct ReaderKey
{
    EVP_PKEY *key = nullptr;
    X509 *certificate = nullptr;
    std::string base64;

    explicit ReaderKey(const char *type = "P-256")
    {
        key = std::string("RSA") == type ? EVP_RSA_gen(2048) : EVP_EC_gen(type);
        certificate = X509_new();
        X509_set_version(certificate, 2);
        ASN1_INTEGER_set(X509_get_serialNumber(certificate), 1);
        X509_gmtime_adj(X509_getm_notBefore(certificate), 0);
        X509_gmtime_adj(X509_getm_notAfter(certificate), 3600);
        X509_NAME_add_entry_by_txt(X509_get_subject_name(certificate), "CN", MBSTRING_ASC,
            reinterpret_cast<const unsigned char *>("reader"), -1, -1, 0);
        X509_set_issuer_name(certificate, X509_get_subject_name(certificate));
        X509_set_pubkey(certificate, key);
        X509_sign(certificate, key, EVP_sha256());
        unsigned char *der = nullptr;
        const int n = i2d_X509(certificate, &der);
        base64.resize(static_cast<std::size_t>((n + 2) / 3 * 4) + 1);
        base64.resize(static_cast<std::size_t>(EVP_EncodeBlock(reinterpret_cast<unsigned char *>(base64.data()), der, n)));
        OPENSSL_free(der);
    }
    ~ReaderKey()
    {
        X509_free(certificate);
        EVP_PKEY_free(key);
    }
    ReaderKey(const ReaderKey &) = delete;
    ReaderKey &operator=(const ReaderKey &) = delete;
};

inline std::string readFile(const std::string &path)
{
    std::ifstream in(path, std::ios::binary);
    return std::string(std::istreambuf_iterator<char>(in), {});
}

inline void writeFile(const std::string &path, const std::string &bytes)
{
    std::ofstream(path, std::ios::binary | std::ios::trunc) << bytes;
}

struct ReadRecord
{
    char kind = 0;
    std::size_t at = 0;
    std::size_t size = 0;
    boost::json::object text;

    std::string str(const char *key) const
    {
        const auto *v = text.if_contains(key);
        return nullptr != v && v->is_string() ? std::string(v->as_string()) : std::string();
    }
};

struct ReadFile
{
    std::string problem; // empty: whole
    std::uint64_t committed = 0;
    std::vector<ReadRecord> records; // the head first

    std::vector<ReadRecord> of(char kind) const
    {
        std::vector<ReadRecord> out;
        for (const ReadRecord &r : records)
        {
            if (kind == r.kind)
            {
                out.push_back(r);
            }
        }
        return out;
    }
};

inline std::uint64_t number(const std::string &b, std::size_t at, int bytes)
{
    std::uint64_t v = 0;
    for (int i = bytes - 1; i >= 0; --i)
    {
        v = v << 8 | static_cast<unsigned char>(b[at + static_cast<std::size_t>(i)]);
    }
    return v;
}

inline ReadFile readRecords(const std::string &path, const ReaderKey &reader)
{
    ReadFile f;
    const std::string b = readFile(path);
    if (b.size() < 16 || "OEUSERS1" != b.substr(0, 8))
    {
        f.problem = "no record file";
        return f;
    }
    f.committed = number(b, 8, 8);
    std::string chain(32, '\0');
    std::size_t at = 16;
    while (at < f.committed)
    {
        if (at + 45 > f.committed || at + 45 + number(b, at, 4) > f.committed || f.committed > b.size())
        {
            f.problem = "a record passes the committed length";
            return f;
        }
        const std::size_t n = number(b, at, 4);
        const std::string framed = chain + b.substr(at, 13 + n);
        unsigned char sum[32];
        SHA256(reinterpret_cast<const unsigned char *>(framed.data()), framed.size(), sum);
        chain.assign(reinterpret_cast<const char *>(sum), 32);
        if (0 != b.compare(at + 13 + n, 32, chain) || number(b, at + 5, 8) != f.records.size())
        {
            f.problem = "the chain is broken at record " + std::to_string(f.records.size());
            return f;
        }
        ReadRecord r;
        r.kind = b[at + 4];
        r.at = at;
        r.size = 45 + n;
        std::string text = b.substr(at + 13, n);
        if ('H' != r.kind)
        {
            BIO *in = BIO_new_mem_buf(text.data(), static_cast<int>(text.size()));
            BIO *out = BIO_new(BIO_s_mem());
            CMS_ContentInfo *cms = d2i_CMS_bio(in, nullptr);
            const bool ok = nullptr != cms && 1 == CMS_decrypt(cms, reader.key, reader.certificate, nullptr, out, 0);
            char *data = nullptr;
            const long size = BIO_get_mem_data(out, &data);
            text.assign(nullptr == data ? "" : data, static_cast<std::size_t>(size < 0 ? 0 : size));
            CMS_ContentInfo_free(cms);
            BIO_free(in);
            BIO_free(out);
            if (!ok)
            {
                f.problem = "record " + std::to_string(f.records.size()) + " does not open";
                return f;
            }
        }
        r.text = boost::json::parse(text).as_object();
        if (r.str("file") != (f.records.empty() ? r.str("file") : f.records[0].str("file"))
            || ('H' != r.kind && r.str("record") != std::to_string(f.records.size())))
        {
            f.problem = "record " + std::to_string(f.records.size()) + " belongs to another place";
            return f;
        }
        f.records.push_back(std::move(r));
        at += 45 + n;
    }
    return f;
}

struct TempDir
{
    std::string path;
    TempDir()
    {
        std::string t = (std::filesystem::temp_directory_path() / "gw-record-XXXXXX").string();
        path = ::mkdtemp(t.data());
    }
    ~TempDir()
    {
        std::error_code ec;
        std::filesystem::remove_all(path, ec);
    }
    TempDir(const TempDir &) = delete;
    TempDir &operator=(const TempDir &) = delete;

    std::vector<std::string> files() const // by age
    {
        std::vector<std::string> out;
        for (const auto &e : std::filesystem::directory_iterator(path))
        {
            if (".rec" == e.path().extension())
            {
                out.push_back(e.path().string());
            }
        }
        std::sort(out.begin(), out.end());
        return out;
    }
};

}

#endif
