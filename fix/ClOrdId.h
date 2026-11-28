#ifndef GATEWAY_FIX_CLORDID_H
#define GATEWAY_FIX_CLORDID_H

#include <cstdint>
#include <optional>
#include <string>
#include <string_view>

// ClOrdId - the reversible mapping between a FIX ClOrdID(11) and the core's 128-bit clientOrderId, with no map held
// anywhere: the 128 bits are the ClOrdID.
//
// Accepted ClOrdID forms (anything else is refused; the session answers SessionRejectReason 5 with RefTagID 11 and
// CLORDID_FORMS_TEXT):
//   UUID form   exactly 36 characters, the canonical lowercase 8-4-4-4-12 hex text of an RFC 9562 variant UUID (the
//               top two bits of byte 8 are 10). Bytes 0..15 of the UUID are the 128 bits (high = bytes 0..7, big
//               endian). An uppercase hex digit is refused: it would come back lowercase and break the client's map.
//   short form  1 to 16 characters, each 0x21..0x7E. Byte i is character i; the bytes after the last character are
//               0x00.
// The forms never share a value: a short form's byte 8 is a printable character or 0x00 (top bit 0), a UUID form's has
// the top bits 10. Neither form encodes 0/0 (a short form's byte 0 is at least 0x21; an RFC variant UUID has a nonzero
// byte 8). A text of 17 to 35 or 37 or more characters is refused; so is a 36-character text that is not a lowercase
// RFC variant UUID (it is longer than a short form).
//
// Rendering 128 bits to tag 11 (renderClOrdId): 0/0 is no ClOrdID (tag 11 omitted); top bits 10 of byte 8: the UUID
// form; else bytes that are a valid short form: the short form; else the lowercase UUID text (a clientOrderId the
// REST surface accepted before it was restricted to the RFC variant; that text is not itself an accepted ClOrdID).
//
// requestId of a NewOrderSingle: the first 16 bytes (high = bytes 0..7, big endian) of SHA-256 over
//   "oe-fix/1" 0x00 SenderCompID 0x00 TargetCompID 0x00 "D" 0x00 ClOrdID
// The 0x00 separators cannot occur in a REST Idempotency-Key (0x21..0x7E only), so a FIX requestId equals a REST one
// only by a SHA-256 collision (or by 2^-128 chance against a raw UUID key). An all-zero result is refused like a nil
// key. CompIDs are in the preimage: two sessions of one user have disjoint requestIds. A cancel carries no request key,
// so there is no cancel requestId.

namespace openexchange { namespace gateway { namespace fix {

struct ClientOrderId
{
    std::int64_t high = 0; // bytes 0..7, big endian
    std::int64_t low = 0;  // bytes 8..15, big endian
    bool none() const noexcept { return 0 == high && 0 == low; }
    friend bool operator==(const ClientOrderId &, const ClientOrderId &) = default;
};

enum class ClOrdIdForm : std::uint8_t
{
    UUID,
    SHORT
};

struct ParsedClOrdId
{
    ClientOrderId id;
    ClOrdIdForm form = ClOrdIdForm::SHORT;
};

inline constexpr std::size_t CLORDID_SHORT_MAX = 16;
inline constexpr std::size_t CLORDID_UUID_CHARS = 36;
inline constexpr const char *CLORDID_FORMS_TEXT =
    "ClOrdID(11) must be 1 to 16 characters 0x21..0x7E, or a lowercase RFC 9562 UUID (8-4-4-4-12 hex)";

// nullopt: refused (not one of the two forms).
std::optional<ParsedClOrdId> parseClOrdId(std::string_view text) noexcept;

// "" for 0/0 (tag 11 omitted); otherwise the form described above.
std::string renderClOrdId(const ClientOrderId &id);

// The requestId of a NewOrderSingle; nullopt when the digest is all zero (refused like a nil key).
std::optional<ClientOrderId> newOrderRequestId(std::string_view senderCompId, std::string_view targetCompId,
    std::string_view clOrdId);

}}}

#endif
