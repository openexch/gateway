#ifndef GATEWAY_TESTS_TLS_TEST_MATERIAL_H
#define GATEWAY_TESTS_TLS_TEST_MATERIAL_H

#include <stdlib.h>

#include <filesystem>
#include <fstream>
#include <memory>
#include <stdexcept>
#include <string>

#include <openssl/evp.h>
#include <openssl/pem.h>
#include <openssl/x509.h>

// Self-signed TLS material made at test time, in a fresh temporary directory removed at the end of the test. No key
// or certificate is ever committed: every run makes its own.

namespace gwtest {

class TlsTestDir
{
public:
    TlsTestDir()
    {
        std::string pattern = (std::filesystem::temp_directory_path() / "gw-fix-tls-XXXXXX").string();
        if (nullptr == mkdtemp(pattern.data()))
        {
            throw std::runtime_error("mkdtemp failed");
        }
        m_dir = pattern;
    }
    ~TlsTestDir()
    {
        std::error_code ignored;
        std::filesystem::remove_all(m_dir, ignored);
    }
    TlsTestDir(const TlsTestDir &) = delete;
    TlsTestDir &operator=(const TlsTestDir &) = delete;

    std::string path(const std::string &name) const { return (m_dir / name).string(); }

    void write(const std::string &name, const std::string &bytes) const
    {
        std::ofstream out(path(name), std::ios::binary | std::ios::trunc);
        out << bytes;
    }

private:
    std::filesystem::path m_dir;
};

struct PkeyFree
{
    void operator()(EVP_PKEY *k) const { EVP_PKEY_free(k); }
};
using Pkey = std::unique_ptr<EVP_PKEY, PkeyFree>;

inline Pkey ecKey()
{
    return Pkey(EVP_EC_gen("P-256"));
}

inline Pkey rsaKey(unsigned bits)
{
    return Pkey(EVP_RSA_gen(bits));
}

inline std::string bioText(BIO *bio)
{
    char *data = nullptr;
    const long n = BIO_get_mem_data(bio, &data);
    std::string out(data, static_cast<std::size_t>(n));
    BIO_free(bio);
    return out;
}

// PEM of the private key; encrypted with `passphrase` when it is not empty.
inline std::string keyPem(EVP_PKEY *key, const std::string &passphrase = std::string())
{
    BIO *bio = BIO_new(BIO_s_mem());
    if (passphrase.empty())
    {
        PEM_write_bio_PrivateKey(bio, key, nullptr, nullptr, 0, nullptr, nullptr);
    }
    else
    {
        PEM_write_bio_PrivateKey(bio, key, EVP_aes_256_cbc(),
            reinterpret_cast<const unsigned char *>(passphrase.data()), static_cast<int>(passphrase.size()), nullptr,
            nullptr);
    }
    return bioText(bio);
}

// A self-signed certificate for CN=localhost, valid from an hour ago for a day.
inline std::string selfSignedPem(EVP_PKEY *key)
{
    X509 *cert = X509_new();
    X509_set_version(cert, 2);
    ASN1_INTEGER_set(X509_get_serialNumber(cert), 1);
    X509_gmtime_adj(X509_getm_notBefore(cert), -3600);
    X509_gmtime_adj(X509_getm_notAfter(cert), 86400);
    X509_set_pubkey(cert, key);
    X509_NAME *name = X509_get_subject_name(cert);
    X509_NAME_add_entry_by_txt(name, "CN", MBSTRING_ASC, reinterpret_cast<const unsigned char *>("localhost"), -1, -1, 0);
    X509_set_issuer_name(cert, name);
    X509_sign(cert, key, EVP_sha256());
    BIO *bio = BIO_new(BIO_s_mem());
    PEM_write_bio_X509(bio, cert);
    X509_free(cert);
    return bioText(bio);
}

}

#endif
