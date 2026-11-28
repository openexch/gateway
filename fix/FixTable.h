#ifndef GATEWAY_FIX_FIX_TABLE_H
#define GATEWAY_FIX_FIX_TABLE_H

#include <cstddef>
#include <cstdint>
#include <span>
#include <string>
#include <string_view>
#include <vector>

// FixTable - the dictionary a FIX codec instance runs on: one table per protocol version. The decoder and the encoder
// (FixDecoder.h, FixEncoder.h) read nothing about FIX but this table, so another version (FIXT.1.1 with a FIX 5.0 SP2
// application table) is a second table plus the rule that selects it, not a second codec.
//
// A table holds:
//   - beginString: the exact BeginString(8) of the version.
//   - fields: the tags this gateway names, sorted by tag, with name, value type, place (header, body, trailer) and,
//     when it has one, the list of values this gateway takes in or sends out.
//   - lastVersionTag and unassignedTags: every tag the version defines is 1..lastVersionTag except unassignedTags. A
//     tag the version does not define (and this gateway's own tags outside `fields`) is an invalid tag number
//     (SessionRejectReason 0); a tag the version defines that the message does not take is 2.
//   - header: the header tags after BeginString, BodyLength and MsgType, in the order the encoder writes them.
//   - messages: the message definitions per direction (a message the gateway receives, sends, or both), each with its
//     body tags in the order the encoder writes them.
//   - msgTypes: every MsgType value of the version with its category. A known application MsgType with no definition
//     for the direction being decoded is "unsupported" (the application layer answers it); a known session MsgType
//     without one is an invalid MsgType (11), as is a value outside this list.
//
// Every header and body rule has one of three uses:
//   USED       the gateway acts on the field; it may be required (missing: 1).
//   IGNORED    the version defines the field for the message (or the header) and its presence cannot change what the
//              client expects to happen; it is checked for format (and against its value list, if it has one) and
//              then not handed on. An ignored field is never required, whatever the version says.
//   REFUSED    the version defines the field for the message, but its meaning cannot be honoured and dropping it would
//              mislead the client: refused (2) with a text naming it as not supported.
// A tag the version defines for the message that has no rule here is refused (2) like REFUSED: the default is strict.
// Repeating groups are not taken by any message of the 4.4 table: a group count tag and its members are REFUSED, and
// validate() refuses a table that uses or ignores a NumInGroup or data tag (the decoder has no group rule yet).
//
// Enumerated values. `values` lists what this gateway accepts (inbound) or writes (outbound) for the tag, which may be
// a subset of the version's full list: a value outside it is refused as an incorrect value (5). An empty list means
// any value of the type. For a UINT tag the values compare as numbers ("007" is 7).

namespace openexchange { namespace gateway { namespace fix {

enum class FieldType : std::uint8_t
{
    STRING,                // 1+ characters 0x20..0x7E
    CHAR,                  // exactly one character 0x21..0x7E
    BOOLEAN,               // Y or N
    UINT,                  // 1+ decimal digits, leading zeros allowed, no sign, at most INT64_MAX
    DECIMAL,               // a price or quantity: the money rule of the REST surface (10^-8 units, no sign/exponent)
    UTC_TIMESTAMP,         // YYYYMMDD-HH:MM:SS or YYYYMMDD-HH:MM:SS.sss
    MULTIPLE_VALUE_STRING, // checked as STRING; its value list compares the whole value
    NUM_IN_GROUP,          // a repeating group count: never defined in a message of a table this codec reads
    DATA,                  // length-prefixed raw data: never defined in a message of a table this codec reads
    LOCAL_MKT_DATE,        // known only to be refused
    FLOAT                  // a signed or percentage number: known only to be refused
};
const char *nameOf(FieldType t) noexcept;

enum class FieldPlace : std::uint8_t
{
    HEADER,
    BODY,
    TRAILER
};

struct FieldDef
{
    int tag;
    std::string_view name;
    FieldType type;
    FieldPlace place;
    std::span<const std::string_view> values; // empty: any value of the type
};

enum class Use : std::uint8_t
{
    USED,
    IGNORED,
    REFUSED
};
const char *nameOf(Use u) noexcept;

struct FieldRule
{
    int tag;
    bool required;
    Use use = Use::USED;
};

enum class Direction : std::uint8_t
{
    IN = 1,  // client to gateway
    OUT = 2, // gateway to client
    BOTH = 3
};
inline bool covers(Direction d, Direction want) noexcept
{
    return 0 != (static_cast<unsigned>(d) & static_cast<unsigned>(want));
}

enum class Category : std::uint8_t
{
    SESSION,
    APPLICATION
};

struct MessageDef
{
    std::string_view msgType;
    std::string_view name;
    Direction direction;
    std::span<const FieldRule> body; // body tags in the order the encoder writes them
};

struct MsgTypeDef
{
    std::string_view msgType;
    std::string_view name;
    Category category;
};

struct Dictionary
{
    std::string_view beginString;
    std::span<const FieldDef> fields;     // sorted by tag
    std::span<const FieldRule> header;    // after 8, 9, 35, in the order the encoder writes them
    std::span<const MessageDef> messages; // at most one definition per (msgType, direction)
    std::span<const MsgTypeDef> msgTypes; // every MsgType of the version
    int lastVersionTag = 0;               // the version defines 1..lastVersionTag ...
    std::span<const int> unassignedTags;  // ... except these (sorted)

    // whether the version defines `tag` (whether or not `fields` names it)
    bool versionDefines(int tag) const noexcept;
    const FieldDef *field(int tag) const noexcept;
    const MsgTypeDef *msgType(std::string_view value) const noexcept;
    // the definition of `msgType` that covers `direction`, or nullptr
    const MessageDef *message(std::string_view msgType, Direction direction) const noexcept;
    // the header rule of `tag` (any use), or nullptr
    const FieldRule *headerRule(int tag) const noexcept;
};

// The FIX 4.4 table (Fix44Table.cpp).
const Dictionary &fix44();

// The most fields a message can hold and still decode: BeginString, BodyLength, MsgType, the used and ignored header
// rules, the largest used and ignored body list and CheckSum. validate() checks every table against it, so the
// decoder's fixed field array never overflows on a message that can be valid.
inline constexpr std::size_t MAX_FIELDS = 64;

// Every structural problem of a table (unsorted or repeated tags, a rule naming an unknown tag or a tag of the wrong
// place, a used or ignored group or data tag, a required rule that is not USED, a value list on a type that has none,
// a repeated (msgType, direction), a message whose fields exceed MAX_FIELDS, a defined message whose MsgType is not
// listed, a named tag of the version's range that the range does not define). Empty: the table is usable.
std::vector<std::string> validate(const Dictionary &d);

}}}

#endif
