#ifndef GATEWAY_FIX_FIX_DECODER_H
#define GATEWAY_FIX_FIX_DECODER_H

#include <cstddef>
#include <cstdint>
#include <optional>
#include <span>
#include <string>
#include <string_view>

#include "FixTable.h"

// FixDecoder - the strict FIX tag=value decoder: one rule per malformed input, the same in every transport mode. It
// holds no session state: sequence numbers, SendingTime against the clock, Logon rules and what to answer are the
// session layer's; the decoder says what the bytes are.
//
// Framing (frame()): a message is 8=<BeginString> SOH 9=<BodyLength> SOH 35=... SOH ... 10=<3 digits> SOH, where
// BodyLength counts the bytes from the one after the BodyLength field's SOH up to and including the SOH before 10=,
// and CheckSum is the byte sum of everything before 10= modulo 256. frame() reads a stream buffer and answers
// INCOMPLETE (wait for more bytes), COMPLETE (the first `length` bytes are one message) or GARBLED. It refuses as early
// as the bytes allow: a wrong first byte, a BodyLength above the size bound, a CheckSum field that cannot be 3 digits
// are refused before the rest arrives, so a buffer never grows past the bound waiting for a frame that cannot be.
//
// A GARBLED frame cannot be trusted (the session layer logs out with garbledText(rule) and closes; never a Reject,
// never silently skipped). The rules, each its own Garble value:
//   BEGIN_STRING_NOT_FIRST  the first field is not 8
//   BEGIN_STRING_VALUE      BeginString is not the table's (FIX.4.4)
//   BODY_LENGTH_NOT_SECOND  the second field is not 9
//   BODY_LENGTH_FORMAT      BodyLength is empty or not decimal digits
//   BODY_LENGTH_MISMATCH    the bytes BodyLength counts do not end with SOH followed by 10=
//   MSG_TYPE_NOT_THIRD      the third field is not 35
//   CHECKSUM_NOT_LAST       a 10 field inside the body; for decode() also bytes after the CheckSum field, or none
//                           after the body BodyLength counts
//   CHECKSUM_FORMAT         CheckSum is not exactly 3 digits followed by SOH
//   CHECKSUM_MISMATCH       CheckSum is not the byte sum modulo 256
//   OVERSIZED               the message is (or would be, by its BodyLength) above maxMessageBytes
//
// Fields (decode() of one complete frame). Every field is <tag>=<value> SOH; the fields are checked in wire order and
// the first refusal is the answer (SessionRejectReason, RefTagID). For each field, in this order:
//   0  INVALID_TAG_NUMBER                 no '=', a tag that is not 1 to 9 digits without a leading zero, or a tag
//                                         the version does not define (RefTagID: the tag when it is a number)
//   13 TAG_APPEARS_MORE_THAN_ONCE         a tag seen before in the message (8, 9 and 35 included)
//   2  TAG_NOT_DEFINED_FOR_MESSAGE_TYPE   a version tag the header or the message has no rule for, or a REFUSED one
//                                         (every repeating group tag included; the text tells "not supported")
//   14 TAG_OUT_OF_ORDER                   a header tag after the first body tag
//   4  TAG_WITHOUT_VALUE                  an empty value
//   6  INCORRECT_DATA_FORMAT              a value that is not of the tag's type, any byte outside 0x20..0x7E included
//   5  VALUE_INCORRECT                    a value outside the tag's value list
// MsgType (always the first body field): empty is 4; a value the table does not list, or a session MsgType without a
// definition for the decoder's direction, is 11 (INVALID_MSG_TYPE); an application MsgType without one is UNSUPPORTED:
// the header fields are checked, the body is not read (the application layer answers it). An IGNORED field passes the
// checks 4, 6 and 5 and is then dropped from the message's getters (FixTable.h). After the last field: a required
// header tag missing, then a required body tag missing, each in table order, is 1 (REQUIRED_TAG_MISSING).
//
// Transport: a decoder is built for a TLS or a plaintext connection; no rule depends on it.

namespace openexchange { namespace gateway { namespace fix {

enum class Garble : std::uint8_t
{
    BEGIN_STRING_NOT_FIRST,
    BEGIN_STRING_VALUE,
    BODY_LENGTH_NOT_SECOND,
    BODY_LENGTH_FORMAT,
    BODY_LENGTH_MISMATCH,
    MSG_TYPE_NOT_THIRD,
    CHECKSUM_NOT_LAST,
    CHECKSUM_FORMAT,
    CHECKSUM_MISMATCH,
    OVERSIZED
};
const char *nameOf(Garble g) noexcept;

// The SessionRejectReason(373) values the decoder answers; the enum value is the wire value.
enum class RejectReason : std::uint8_t
{
    INVALID_TAG_NUMBER = 0,
    REQUIRED_TAG_MISSING = 1,
    TAG_NOT_DEFINED_FOR_MESSAGE_TYPE = 2,
    TAG_WITHOUT_VALUE = 4,
    VALUE_INCORRECT = 5,
    INCORRECT_DATA_FORMAT = 6,
    INVALID_MSG_TYPE = 11,
    TAG_APPEARS_MORE_THAN_ONCE = 13,
    TAG_OUT_OF_ORDER = 14
};
const char *nameOf(RejectReason r) noexcept;

enum class Transport : std::uint8_t
{
    TLS,
    PLAINTEXT
};

struct DecoderOptions
{
    std::size_t maxMessageBytes = 4096;  // the whole message, 8= to the SOH after CheckSum
    Transport transport = Transport::TLS;
    Direction direction = Direction::IN; // which definitions a MsgType is read with (OUT: the gateway's own output)
};

struct FrameResult
{
    enum class Status : std::uint8_t
    {
        INCOMPLETE,
        COMPLETE,
        GARBLED
    };
    Status status = Status::INCOMPLETE;
    std::size_t length = 0; // COMPLETE: the message's bytes
    Garble garble = Garble::BEGIN_STRING_NOT_FIRST; // GARBLED: the rule; INCOMPLETE: the rule if the input ended here
};

// One field of a decoded message. `number` holds the value read by type: UINT the number, DECIMAL the 10^-8 units,
// UTC_TIMESTAMP the milliseconds since the epoch, BOOLEAN 1 or 0; 0 for the other types.
struct Field
{
    int tag = 0;
    std::string_view value;
    const FieldDef *def = nullptr;
    std::int64_t number = 0;
    bool ignored = false; // an IGNORED field: listed by fields(), never returned by find() and the getters
};

// A decoded message: views into the decoded bytes (valid while they are), the fields from MsgType on in wire order
// (BeginString, BodyLength and CheckSum are not listed).
class Message
{
public:
    std::string_view msgType() const noexcept { return msgType_; }
    const MessageDef *def() const noexcept { return def_; }
    std::span<const Field> fields() const noexcept { return { fields_, count_ }; }
    const Field *find(int tag) const noexcept;
    bool has(int tag) const noexcept { return nullptr != find(tag); }
    std::optional<std::string_view> text(int tag) const noexcept;
    std::optional<std::int64_t> number(int tag) const noexcept; // UINT, DECIMAL, UTC_TIMESTAMP
    std::optional<bool> flag(int tag) const noexcept;
    std::optional<char> character(int tag) const noexcept;

private:
    friend class Decoder;
    Field *slot(int tag) noexcept;
    std::string_view msgType_;
    const MessageDef *def_ = nullptr;
    Field fields_[MAX_FIELDS];
    std::size_t count_ = 0;
};

struct DecodeResult
{
    enum class Outcome : std::uint8_t
    {
        MESSAGE,
        REJECT,
        UNSUPPORTED,
        GARBLED
    };
    Outcome outcome = Outcome::GARBLED;
    Garble garble = Garble::BEGIN_STRING_NOT_FIRST;             // GARBLED
    RejectReason reason = RejectReason::INVALID_TAG_NUMBER; // REJECT
    int refTagId = 0;                                       // REJECT: RefTagID(371), 0 = none
    std::string text;                                       // REJECT: a Text(58) naming the tag and the rule
    // REJECT, UNSUPPORTED, MESSAGE: the MsgType value when it is a String value (for 11 the value refused), else empty
    std::string_view msgType;
    // every outcome but GARBLED: the first MsgSeqNum(34) and PossDupFlag(43) of the header that read as their type,
    // whether or not the message was refused
    std::optional<std::int64_t> msgSeqNum;
    std::optional<bool> possDup;
    Message message; // MESSAGE (UNSUPPORTED: msgType and the header fields)
};

class Decoder
{
public:
    Decoder(const Dictionary &dictionary, DecoderOptions options);

    FrameResult frame(std::string_view buffer) const noexcept;
    // `bytes` is one message (frame() answered COMPLETE with this length); anything else is GARBLED with the rule a
    // truncation or the extra bytes break.
    DecodeResult decode(std::string_view bytes) const;
    // "garbled message: <rule>", the Logout text of a GARBLED frame
    std::string garbledText(Garble g) const;

    const Dictionary &dictionary() const noexcept { return dict_; }
    const DecoderOptions &options() const noexcept { return options_; }

private:
    const Dictionary &dict_;
    DecoderOptions options_;
};

}}}

#endif
