#include "FixTransport.h"

#include <openssl/crypto.h>
#include <openssl/err.h>
#include <openssl/ssl.h>

#include "TlsMaterial.h"
#include "gateway/common/AuthMaterial.h"

namespace openexchange { namespace gateway { namespace fix {

namespace {

constexpr const char *TLS13_SUITES = "TLS_AES_256_GCM_SHA384:TLS_CHACHA20_POLY1305_SHA256:TLS_AES_128_GCM_SHA256";
constexpr const char *TLS12_CIPHERS = "ECDHE-ECDSA-AES256-GCM-SHA384:ECDHE-RSA-AES256-GCM-SHA384:"
                                      "ECDHE-ECDSA-CHACHA20-POLY1305:ECDHE-RSA-CHACHA20-POLY1305:"
                                      "ECDHE-ECDSA-AES128-GCM-SHA256:ECDHE-RSA-AES128-GCM-SHA256";
constexpr const char *GROUPS = "X25519:P-256:P-384";
constexpr int SECURITY_LEVEL = 2;

std::string opensslReason()
{
    std::string out;
    while (const unsigned long e = ERR_get_error())
    {
        char buffer[256];
        ERR_error_string_n(e, buffer, sizeof(buffer));
        out += (out.empty() ? "" : "; ") + std::string(buffer);
    }
    return out.empty() ? std::string("no OpenSSL reason") : out;
}

}

const char *nameOf(FixTransportMode m) noexcept
{
    return FixTransportMode::TLS == m ? "tls" : "plaintext";
}

const char *nameOf(TlsMinVersion v) noexcept
{
    return TlsMinVersion::TLS1_3 == v ? "1.3" : "1.2";
}

FixTransportSettings readFixTransportSettings(SettingsReader &r)
{
    FixTransportSettings s;
    const int tls = r.choice("FIX_TLS", { "on", "off" }, 0);
    const bool allowPlaintext = r.flag01("FIX_ALLOW_PLAINTEXT", false);
#ifdef GW_NC_FIX_PLAINTEXT_ONE_SETTING
    // test-only control: FIX_TLS=off alone selects plaintext
    const bool plaintext = 1 == tls;
    (void)allowPlaintext;
#else
    const bool plaintext = 1 == tls && allowPlaintext;
    bool combination = true;
    if (1 == tls && !allowPlaintext)
    {
        r.problem("FIX_TLS=off needs FIX_ALLOW_PLAINTEXT=1 as well: plaintext FIX is for development only");
        combination = false;
    }
    if (1 != tls && allowPlaintext)
    {
        r.problem("FIX_ALLOW_PLAINTEXT=1 needs FIX_TLS=off as well: plaintext is allowed only with both set");
        combination = false;
    }
    if (!combination)
    {
        // the mode is unknown: the TLS settings are neither required nor refused until the two agree
        for (const char *name : { "FIX_TLS_MIN_VERSION", "FIX_TLS_CERT_FILE", "FIX_TLS_KEY_FILE" })
        {
            r.raw(name);
        }
        return s;
    }
#endif
    if (plaintext)
    {
        s.mode = FixTransportMode::PLAINTEXT;
        for (const char *name : { "FIX_TLS_MIN_VERSION", "FIX_TLS_CERT_FILE", "FIX_TLS_KEY_FILE" })
        {
            if (r.raw(name))
            {
                r.problem(std::string(name) + " is set but FIX_TLS=off: unset it, or turn TLS on");
            }
        }
        r.record("FIX_TLS_CERT_FILE", "(unset)", "unset");
        r.record("FIX_TLS_KEY_FILE", "(unset)", "unset");
        return s;
    }
    s.mode = FixTransportMode::TLS;
    s.minVersion = 1 == r.choice("FIX_TLS_MIN_VERSION", { "1.3", "1.2" }, 0) ? TlsMinVersion::TLS1_2
                                                                           : TlsMinVersion::TLS1_3;
    s.certFile = r.requiredString("FIX_TLS_CERT_FILE", "the path of a PEM certificate chain, leaf first");
    s.keyFile = r.requiredString("FIX_TLS_KEY_FILE", "the path of the leaf's unencrypted PEM private key");
    return s;
}

std::shared_ptr<TlsMaterial> loadTlsMaterial(const FixTransportSettings &settings, std::vector<std::string> &errors)
{
    const std::size_t before = errors.size();
    auto material = std::make_shared<TlsMaterial>();
    material->minVersion = settings.minVersion;
    SSL_CTX *ctx = material->context.native_handle();
    ERR_clear_error();

    bool policy = true;
#ifndef GW_NC_FIX_TLS_NO_FLOOR
    policy = policy &&
        1 == SSL_CTX_set_min_proto_version(ctx, TlsMinVersion::TLS1_3 == settings.minVersion ? TLS1_3_VERSION
                                                                                             : TLS1_2_VERSION);
#endif
    policy = policy && 1 == SSL_CTX_set_max_proto_version(ctx, TLS1_3_VERSION);
    SSL_CTX_set_security_level(ctx, SECURITY_LEVEL);
    SSL_CTX_set_options(ctx, SSL_OP_NO_SSLv3 | SSL_OP_NO_TLSv1 | SSL_OP_NO_TLSv1_1 | SSL_OP_NO_COMPRESSION |
            SSL_OP_NO_RENEGOTIATION | SSL_OP_CIPHER_SERVER_PREFERENCE | SSL_OP_NO_TICKET);
    SSL_CTX_set_session_cache_mode(ctx, SSL_SESS_CACHE_OFF);
    SSL_CTX_set_verify(ctx, SSL_VERIFY_NONE, nullptr);
    policy = policy && 1 == SSL_CTX_set_ciphersuites(ctx, TLS13_SUITES);
    policy = policy && 1 == SSL_CTX_set_cipher_list(ctx, TLS12_CIPHERS);
    policy = policy && 1 == SSL_CTX_set1_groups_list(ctx, GROUPS);
    if (!policy)
    {
        errors.push_back("FIX TLS: the OpenSSL build refused the TLS policy: " + opensslReason());
        return nullptr;
    }
    // an encrypted key is refused: no passphrase is ever read
    material->context.set_password_callback(
        [](std::size_t, boost::asio::ssl::context::password_purpose) { return std::string(); });

    std::string cert;
    std::string why;
    if (!readCredentialFile(settings.certFile, cert, why))
    {
        errors.push_back("FIX_TLS_CERT_FILE: cannot read " + settings.certFile + ": " + why);
    }
    else
    {
        boost::system::error_code ec;
        material->context.use_certificate_chain(boost::asio::buffer(cert), ec);
        if (ec)
        {
            errors.push_back("FIX_TLS_CERT_FILE " + settings.certFile +
                ": not a PEM certificate chain the TLS policy accepts: " + ec.message() + " (" + opensslReason() + ")");
        }
    }
    std::string key;
    if (!readCredentialFile(settings.keyFile, key, why))
    {
        errors.push_back("FIX_TLS_KEY_FILE: cannot read " + settings.keyFile + ": " + why);
    }
    else
    {
        boost::system::error_code ec;
        material->context.use_private_key(boost::asio::buffer(key), boost::asio::ssl::context::pem, ec);
        OPENSSL_cleanse(key.data(), key.size());
        if (ec)
        {
            errors.push_back("FIX_TLS_KEY_FILE " + settings.keyFile +
                ": not an unencrypted PEM private key the TLS policy accepts: " + ec.message() + " (" +
                opensslReason() + ")");
        }
    }
    if (errors.size() == before && 1 != SSL_CTX_check_private_key(ctx))
    {
        errors.push_back("FIX_TLS_KEY_FILE " + settings.keyFile + " does not match the certificate of FIX_TLS_CERT_FILE " +
            settings.certFile + " (" + opensslReason() + ")");
    }
    ERR_clear_error();
    if (errors.size() != before)
    {
        return nullptr;
    }
    return material;
}

}}}
