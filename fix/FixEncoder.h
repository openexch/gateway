#ifndef GATEWAY_FIX_FIX_ENCODER_H
#define GATEWAY_FIX_FIX_ENCODER_H

#include <cstddef>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>

#include "FixTable.h"

// FixEncoder - the outbound messages, written by the same table the decoder reads. An OutMessage collects the body
// fields of one definition the table has for the gateway's direction (OUT or BOTH), each through the setter of its
// type; encode() writes 8, 9, 35, the header in table order, the body in table order (whatever order the setters ran
// in, so one set of values gives one byte string), and 10. Nothing malformed leaves: the first problem sticks and
// encode() returns it instead of bytes.
//
// Values: text (STRING, MULTIPLE_VALUE_STRING, CHAR of one character): 1+ characters 0x20..0x7E (CHAR 0x21..0x7E);
// decimal (DECIMAL): 10^-8 units, not negative, written by the one formatter of FixValues.h; number (UINT): not
// negative; timestamp (UTC_TIMESTAMP): milliseconds since the epoch, written YYYYMMDD-HH:MM:SS.sss; flag (BOOLEAN): Y
// or N. A value list of the table is checked on every tag that has one.
//
// Header: SenderCompID(49), TargetCompID(56), MsgSeqNum(34) from 1, SendingTime(52); PossDupFlag(43)=Y and
// OrigSendingTime(122) together or not at all (a resent message carries both).

namespace openexchange { namespace gateway { namespace fix {

enum class EncodeError : std::uint8_t
{
    NONE,
    NO_DEFINITION,     // the table defines no such MsgType for the gateway's direction
    TAG_NOT_DEFINED,   // the tag is not a body tag of the message
    WRONG_TYPE,        // a setter of another type than the tag's
    SET_TWICE,         // the tag was set already
    BAD_VALUE,         // empty, a character outside the type's range, negative, a timestamp outside 0000-9999
    VALUE_NOT_LISTED,  // outside the tag's value list
    REQUIRED_MISSING,  // a required body tag not set
    BAD_HEADER,        // a CompID that is not a String value, MsgSeqNum below 1, a bad time, 43 and 122 not together
    OVERSIZED          // the message would be above the size bound
};
const char *nameOf(EncodeError e) noexcept;

struct OutHeader
{
    std::string_view senderCompId;
    std::string_view targetCompId;
    std::int64_t msgSeqNum = 0;
    std::int64_t sendingTimeMs = 0;
    bool possDup = false;
    std::optional<std::int64_t> origSendingTimeMs;
};

class OutMessage
{
public:
    OutMessage(const Dictionary &dictionary, std::string_view msgType);

    OutMessage &text(int tag, std::string_view value);
    OutMessage &decimal(int tag, std::int64_t units);
    OutMessage &number(int tag, std::int64_t value);
    OutMessage &timestamp(int tag, std::int64_t epochMs);
    OutMessage &flag(int tag, bool value);

    EncodeError error() const noexcept { return error_; }
    int errorTag() const noexcept { return errorTag_; } // the tag the error is about, 0 when none
    std::string_view msgType() const noexcept { return msgType_; }

    // The whole message into `out` (replaced); on an error `out` is left empty and the error returned.
    EncodeError encode(const OutHeader &header, std::size_t maxMessageBytes, std::string &out) const;

private:
    // the slot of `tag` in the definition's body for a setter of `type`, or nullptr after recording the error
    struct Slot
    {
        std::size_t offset = 0;
        std::size_t length = 0;
        bool set = false;
    };
    Slot *slotFor(int tag, FieldType type);
    void fail(EncodeError e, int tag) noexcept;
    void store(Slot &slot, const std::string &formatted);

    const Dictionary &dict_;
    std::string_view msgType_;
    const MessageDef *def_ = nullptr;
    Slot slots_[MAX_FIELDS];
    std::string values_; // the formatted values, back to back
    EncodeError error_ = EncodeError::NONE;
    int errorTag_ = 0;
};

}}}

#endif
