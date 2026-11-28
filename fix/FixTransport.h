#ifndef GATEWAY_FIX_FIX_TRANSPORT_H
#define GATEWAY_FIX_FIX_TRANSPORT_H

#include <cstdint>
#include <memory>
#include <string>
#include <vector>

#include "gateway/common/SettingsReader.h"

// FixTransport - how FIX connections are carried: TLS in the gateway process (the only production mode), or plaintext
// for development. TLS terminated in front of the gateway is not supported.
//
// Settings (read with the strict reader, every problem in one pass):
//   FIX_TLS              on (default) or off
//   FIX_ALLOW_PLAINTEXT  0 (default) or 1
//   FIX_TLS_MIN_VERSION  1.3 (default) or 1.2
//   FIX_TLS_CERT_FILE    PEM certificate chain, leaf first (required with TLS)
//   FIX_TLS_KEY_FILE     PEM private key of the leaf, unencrypted (required with TLS)
// Plaintext needs both FIX_TLS=off and FIX_ALLOW_PLAINTEXT=1; either one alone is a problem. In plaintext mode a TLS
// setting that is set (min version, certificate, key) is a problem too: it would mean nothing.
//
// TLS policy (loadTlsMaterial):
//   versions      the floor of FIX_TLS_MIN_VERSION up to TLS 1.3; SSLv3, TLS 1.0 and TLS 1.1 never
//   TLS 1.3       TLS_AES_256_GCM_SHA384, TLS_CHACHA20_POLY1305_SHA256, TLS_AES_128_GCM_SHA256
//   TLS 1.2       ECDHE key exchange with an AEAD cipher only (AES-GCM, ChaCha20-Poly1305), server preference
//   groups        X25519, P-256, P-384
//   security      OpenSSL security level 2 (RSA keys of 2048 bits and more, EC of 224 and more, no SHA-1 signatures)
//   off           renegotiation, compression, session tickets and the session cache (every connection does a full
//                 handshake: FIX sessions are long and the gateway holds no state across connections)
//   clients       no client certificate is asked for: the Logon credential identifies the session
// The certificate and key files are read once, at boot; a missing or unreadable file, a file that is not PEM, an
// encrypted key (no passphrase is ever read), a key that does not match the certificate and a key below the security
// level are problems naming the setting and the path.

namespace openexchange { namespace gateway { namespace fix {

enum class FixTransportMode : std::uint8_t
{
    TLS,
    PLAINTEXT
};
const char *nameOf(FixTransportMode m) noexcept; // "tls", "plaintext" (for /health)

enum class TlsMinVersion : std::uint8_t
{
    TLS1_3,
    TLS1_2
};
const char *nameOf(TlsMinVersion v) noexcept; // "1.3", "1.2"

struct FixTransportSettings
{
    FixTransportMode mode = FixTransportMode::TLS;
    TlsMinVersion minVersion = TlsMinVersion::TLS1_3;
    std::string certFile;
    std::string keyFile;
};

FixTransportSettings readFixTransportSettings(SettingsReader &r);

// The loaded server context (opaque: Asio ssl and OpenSSL stay inside the fix sources).
struct TlsMaterial;
// nullptr with every problem appended to `errors`. Only for FixTransportMode::TLS.
std::shared_ptr<TlsMaterial> loadTlsMaterial(const FixTransportSettings &settings, std::vector<std::string> &errors);

}}}

#endif
