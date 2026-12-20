#ifndef GATEWAY_COMMON_JWT_H
#define GATEWAY_COMMON_JWT_H

#include <cstdint>
#include <string>
#include <string_view>

// Jwt - verification of an HS256 compact JWS (RFC 7515, 7519), the only JWT form the gateway accepts. Every part takes
// an exact member set; anything outside it refuses the token:
//   - three unpadded base64url parts, each JSON object naming every key once;
//   - the header is exactly {"alg":"HS256","typ":"JWT"}: both members required, no other (crit, kid, jku, x5u, ...);
//   - the signature is HMAC-SHA256(secret, header "." payload), compared in constant time;
//   - the payload takes sub, exp, nbf and iat, nothing else: "exp" required (a NumericDate; now >= exp is expired),
//     "nbf" honoured when present (now < nbf is not yet valid), "iat" a NumericDate when present (it decides nothing),
//     and "sub" required: a JSON string of decimal digits, a positive int64, which is the userId. No claim can name
//     another user.
// Times are wall-clock seconds; there is no leeway.

namespace openexchange { namespace gateway { namespace jwt {

enum class Verdict : std::uint8_t
{
    OK,
    MALFORMED,       // not three base64url parts of JSON objects (a key named twice included)
    BAD_HEADER,      // the header is not exactly {"alg":"HS256","typ":"JWT"}
    BAD_SIGNATURE,
    MISSING_EXP,
    EXPIRED,
    NOT_YET_VALID,
    BAD_SUBJECT,     // sub missing, not a string of digits, or not a positive int64
    UNKNOWN_CLAIM    // a payload member other than sub, exp, nbf and iat, or an iat that is not a NumericDate
};
const char *nameOf(Verdict v) noexcept;

struct Result
{
    Verdict verdict = Verdict::MALFORMED;
    std::int64_t userId = 0;
    double expiresAtSeconds = 0.0; // NumericDate from exp; meaningful only for OK
};

Result verifyHs256(std::string_view token, std::string_view secret, std::int64_t nowSeconds);

// Test support: a signed token with the given header and payload JSON (no validation).
std::string signHs256(std::string_view headerJson, std::string_view payloadJson, std::string_view secret);

}}}

#endif
