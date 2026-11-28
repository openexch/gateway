#include "FixDecoder.h"

#include "FixValues.h"

// Test-only controls (never in a published build), each switching one rule off:
//   GW_NC_FIX_NO_CHECKSUM             the CheckSum value is not compared
//   GW_NC_FIX_LAX_BODYLENGTH          the frame ends at the first SOH 10= after MsgType, whatever BodyLength says
//   GW_NC_FIX_DUP_TAG_LAST_WINS       a repeated tag replaces the earlier value
//   GW_NC_FIX_UNKNOWN_TAG_IGNORED     a tag outside the table is skipped
//   GW_NC_FIX_PLAINTEXT_RULES_DIFFER  a plaintext decoder takes an empty value to the type check
//   GW_NC_FIX_REFUSED_IGNORED         a REFUSED field is taken as IGNORED

namespace openexchange { namespace gateway { namespace fix {

namespace {

using Status = FrameResult::Status;

FrameResult incomplete(Garble g) noexcept
{
    return FrameResult{ Status::INCOMPLETE, 0, g };
}

FrameResult garbled(Garble g) noexcept
{
    return FrameResult{ Status::GARBLED, 0, g };
}

// a tag of 1 to 9 digits without a leading zero; 0 when the text is not one
int parseTag(std::string_view t) noexcept
{
    if (t.empty() || t.size() > 9 || '0' == t[0])
    {
        return 0;
    }
    int tag = 0;
    for (const char c : t)
    {
        if (c < '0' || c > '9')
        {
            return 0;
        }
        tag = tag * 10 + (c - '0');
    }
    return tag;
}

// A field's value against its definition: nullopt when it is taken (`number` set by type).
std::optional<RejectReason> checkValue(const FieldDef &def, std::string_view value, Transport transport,
    std::int64_t &number)
{
    number = 0;
    bool emptyIsItsOwnRule = true;
#ifdef GW_NC_FIX_PLAINTEXT_RULES_DIFFER
    emptyIsItsOwnRule = Transport::PLAINTEXT != transport;
#else
    (void)transport;
#endif
    if (value.empty() && emptyIsItsOwnRule)
    {
        return RejectReason::TAG_WITHOUT_VALUE;
    }
    bool ok = false;
    switch (def.type)
    {
    case FieldType::STRING:
    case FieldType::MULTIPLE_VALUE_STRING:
        ok = isStringValue(value);
        break;
    case FieldType::CHAR:
        ok = 1 == value.size() && isCharValue(value[0]);
        break;
    case FieldType::BOOLEAN:
        if (const auto b = parseBoolean(value))
        {
            ok = true;
            number = *b ? 1 : 0;
        }
        break;
    case FieldType::UINT:
        if (const auto n = parseUInt(value))
        {
            ok = true;
            number = *n;
        }
        break;
    case FieldType::DECIMAL:
        if (const auto n = parseDecimal(value))
        {
            ok = true;
            number = *n;
        }
        break;
    case FieldType::UTC_TIMESTAMP:
        if (const auto n = parseUtcTimestamp(value))
        {
            ok = true;
            number = *n;
        }
        break;
    case FieldType::NUM_IN_GROUP:
    case FieldType::DATA:
    case FieldType::LOCAL_MKT_DATE:
    case FieldType::FLOAT:
        ok = false; // never defined in a message of a valid table
        break;
    }
    if (!ok)
    {
        return RejectReason::INCORRECT_DATA_FORMAT;
    }
    if (!def.values.empty())
    {
        bool listed = false;
        for (const std::string_view v : def.values)
        {
            listed = listed || (FieldType::UINT == def.type ? parseUInt(v) == number : v == value);
        }
        if (!listed)
        {
            return RejectReason::VALUE_INCORRECT;
        }
    }
    return std::nullopt;
}

std::string tagName(const Dictionary &d, int tag)
{
    const FieldDef *f = d.field(tag);
    return std::to_string(tag) + (nullptr == f ? std::string() : " (" + std::string(f->name) + ")");
}

}

const char *nameOf(Garble g) noexcept
{
    switch (g)
    {
    case Garble::BEGIN_STRING_NOT_FIRST: return "BEGIN_STRING_NOT_FIRST";
    case Garble::BEGIN_STRING_VALUE: return "BEGIN_STRING_VALUE";
    case Garble::BODY_LENGTH_NOT_SECOND: return "BODY_LENGTH_NOT_SECOND";
    case Garble::BODY_LENGTH_FORMAT: return "BODY_LENGTH_FORMAT";
    case Garble::BODY_LENGTH_MISMATCH: return "BODY_LENGTH_MISMATCH";
    case Garble::MSG_TYPE_NOT_THIRD: return "MSG_TYPE_NOT_THIRD";
    case Garble::CHECKSUM_NOT_LAST: return "CHECKSUM_NOT_LAST";
    case Garble::CHECKSUM_FORMAT: return "CHECKSUM_FORMAT";
    case Garble::CHECKSUM_MISMATCH: return "CHECKSUM_MISMATCH";
    case Garble::OVERSIZED: return "OVERSIZED";
    }
    return "?";
}

const char *nameOf(RejectReason r) noexcept
{
    switch (r)
    {
    case RejectReason::INVALID_TAG_NUMBER: return "INVALID_TAG_NUMBER";
    case RejectReason::REQUIRED_TAG_MISSING: return "REQUIRED_TAG_MISSING";
    case RejectReason::TAG_NOT_DEFINED_FOR_MESSAGE_TYPE: return "TAG_NOT_DEFINED_FOR_MESSAGE_TYPE";
    case RejectReason::TAG_WITHOUT_VALUE: return "TAG_WITHOUT_VALUE";
    case RejectReason::VALUE_INCORRECT: return "VALUE_INCORRECT";
    case RejectReason::INCORRECT_DATA_FORMAT: return "INCORRECT_DATA_FORMAT";
    case RejectReason::INVALID_MSG_TYPE: return "INVALID_MSG_TYPE";
    case RejectReason::TAG_APPEARS_MORE_THAN_ONCE: return "TAG_APPEARS_MORE_THAN_ONCE";
    case RejectReason::TAG_OUT_OF_ORDER: return "TAG_OUT_OF_ORDER";
    }
    return "?";
}

const Field *Message::find(int tag) const noexcept
{
    for (std::size_t i = 0; i < count_; ++i)
    {
        if (fields_[i].tag == tag && !fields_[i].ignored)
        {
            return &fields_[i];
        }
    }
    return nullptr;
}

Field *Message::slot(int tag) noexcept
{
    for (std::size_t i = 0; i < count_; ++i)
    {
        if (fields_[i].tag == tag)
        {
            return &fields_[i];
        }
    }
    return nullptr;
}

std::optional<std::string_view> Message::text(int tag) const noexcept
{
    const Field *f = find(tag);
    return nullptr == f ? std::nullopt : std::optional<std::string_view>(f->value);
}

std::optional<std::int64_t> Message::number(int tag) const noexcept
{
    const Field *f = find(tag);
    if (nullptr == f)
    {
        return std::nullopt;
    }
    const FieldType t = f->def->type;
    return FieldType::UINT == t || FieldType::DECIMAL == t || FieldType::UTC_TIMESTAMP == t
        ? std::optional<std::int64_t>(f->number)
        : std::nullopt;
}

std::optional<bool> Message::flag(int tag) const noexcept
{
    const Field *f = find(tag);
    return nullptr == f || FieldType::BOOLEAN != f->def->type ? std::nullopt : std::optional<bool>(0 != f->number);
}

std::optional<char> Message::character(int tag) const noexcept
{
    const Field *f = find(tag);
    return nullptr == f || FieldType::CHAR != f->def->type ? std::nullopt : std::optional<char>(f->value[0]);
}

Decoder::Decoder(const Dictionary &dictionary, DecoderOptions options) : dict_(dictionary), options_(options)
{
}

std::string Decoder::garbledText(Garble g) const
{
    std::string rule;
    switch (g)
    {
    case Garble::BEGIN_STRING_NOT_FIRST: rule = "BeginString(8) is not the first field"; break;
    case Garble::BEGIN_STRING_VALUE: rule = "BeginString is not " + std::string(dict_.beginString); break;
    case Garble::BODY_LENGTH_NOT_SECOND: rule = "BodyLength(9) is not the second field"; break;
    case Garble::BODY_LENGTH_FORMAT: rule = "BodyLength is not a number"; break;
    case Garble::BODY_LENGTH_MISMATCH: rule = "BodyLength does not match the message"; break;
    case Garble::MSG_TYPE_NOT_THIRD: rule = "MsgType(35) is not the third field"; break;
    case Garble::CHECKSUM_NOT_LAST: rule = "CheckSum(10) is not the last field"; break;
    case Garble::CHECKSUM_FORMAT: rule = "CheckSum is not 3 digits"; break;
    case Garble::CHECKSUM_MISMATCH: rule = "CheckSum is wrong"; break;
    case Garble::OVERSIZED: rule = "message above " + std::to_string(options_.maxMessageBytes) + " bytes"; break;
    }
    return "garbled message: " + rule;
}

FrameResult Decoder::frame(std::string_view b) const noexcept
{
    const std::size_t max = options_.maxMessageBytes;
    std::size_t pos = 0;
    // 8=<BeginString> SOH
    for (const char c : std::string_view("8="))
    {
        if (pos >= b.size())
        {
            return incomplete(Garble::BEGIN_STRING_NOT_FIRST);
        }
        if (b[pos++] != c)
        {
            return garbled(Garble::BEGIN_STRING_NOT_FIRST);
        }
    }
    for (std::size_t i = 0; i <= dict_.beginString.size(); ++i)
    {
        const char want = i < dict_.beginString.size() ? dict_.beginString[i] : SOH;
        if (pos >= b.size())
        {
            return incomplete(Garble::BEGIN_STRING_VALUE);
        }
        if (b[pos++] != want)
        {
            return garbled(Garble::BEGIN_STRING_VALUE);
        }
    }
    // 9=<digits> SOH
    for (const char c : std::string_view("9="))
    {
        if (pos >= b.size())
        {
            return incomplete(Garble::BODY_LENGTH_NOT_SECOND);
        }
        if (b[pos++] != c)
        {
            return garbled(Garble::BODY_LENGTH_NOT_SECOND);
        }
    }
    const std::size_t digitsAt = pos;
    std::size_t bodyLength = 0;
    for (;;)
    {
        if (pos >= max)
        {
            return garbled(Garble::OVERSIZED);
        }
        if (pos >= b.size())
        {
            return incomplete(Garble::BODY_LENGTH_FORMAT);
        }
        const char c = b[pos];
        if (SOH == c)
        {
            break;
        }
        if (c < '0' || c > '9')
        {
            return garbled(Garble::BODY_LENGTH_FORMAT);
        }
        bodyLength = bodyLength * 10 + static_cast<std::size_t>(c - '0');
        if (bodyLength > max)
        {
            return garbled(Garble::OVERSIZED);
        }
        ++pos;
    }
    if (pos == digitsAt)
    {
        return garbled(Garble::BODY_LENGTH_FORMAT);
    }
    const std::size_t bodyAt = ++pos;
    // 35= first in the body
    for (std::size_t i = 0; i < 3; ++i)
    {
        if (bodyAt + i >= b.size())
        {
            return incomplete(Garble::MSG_TYPE_NOT_THIRD);
        }
        if (b[bodyAt + i] != "35="[i])
        {
            return garbled(Garble::MSG_TYPE_NOT_THIRD);
        }
    }
#ifdef GW_NC_FIX_LAX_BODYLENGTH
    {
        const std::size_t at = b.find("\x01" "10=", bodyAt);
        if (std::string_view::npos == at)
        {
            return incomplete(Garble::BODY_LENGTH_MISMATCH);
        }
        bodyLength = at + 1 - bodyAt;
    }
#endif
    const std::size_t bodyEnd = bodyAt + bodyLength;
    const std::size_t total = bodyEnd + 7;
    if (total > max)
    {
        return garbled(Garble::OVERSIZED);
    }
    if (b.size() < bodyEnd)
    {
        return incomplete(Garble::BODY_LENGTH_MISMATCH);
    }
    if (SOH != b[bodyEnd - 1])
    {
        return garbled(Garble::BODY_LENGTH_MISMATCH);
    }
    // 10=<3 digits> SOH
    for (std::size_t i = 0; i < 7; ++i)
    {
        const std::size_t at = bodyEnd + i;
        const Garble rule = i < 3 ? Garble::BODY_LENGTH_MISMATCH : Garble::CHECKSUM_FORMAT;
        if (at >= b.size())
        {
            // input that ends here has no CheckSum field after its body
            return incomplete(i < 3 ? Garble::CHECKSUM_NOT_LAST : Garble::CHECKSUM_FORMAT);
        }
        const char c = b[at];
        const bool ok = i < 3 ? c == "10="[i] : i < 6 ? c >= '0' && c <= '9' : SOH == c;
        if (!ok)
        {
            return garbled(rule);
        }
    }
#ifndef GW_NC_FIX_NO_CHECKSUM
    const unsigned stated = static_cast<unsigned>((b[bodyEnd + 3] - '0') * 100 + (b[bodyEnd + 4] - '0') * 10 +
        (b[bodyEnd + 5] - '0'));
    if (stated != checksum(b.substr(0, bodyEnd)))
    {
        return garbled(Garble::CHECKSUM_MISMATCH);
    }
#endif
    return FrameResult{ Status::COMPLETE, total, Garble::BEGIN_STRING_NOT_FIRST };
}

DecodeResult Decoder::decode(std::string_view b) const
{
    DecodeResult r;
    const FrameResult f = frame(b);
    if (Status::COMPLETE != f.status)
    {
        r.outcome = DecodeResult::Outcome::GARBLED;
        r.garble = f.garble;
        return r;
    }
    if (f.length != b.size())
    {
        r.outcome = DecodeResult::Outcome::GARBLED;
        r.garble = Garble::CHECKSUM_NOT_LAST;
        return r;
    }
    // the body: from after the BodyLength field to the SOH before 10=
    const std::size_t bodyEnd = f.length - 7;
    const std::size_t bodyAt = b.find(SOH, 2 + dict_.beginString.size() + 1 + 2) + 1;
    {
        // a 10 field inside the body: the frame's CheckSum is not the last field
        const std::string_view inner = b.substr(bodyAt - 1, bodyEnd - bodyAt);
        if (std::string_view::npos != inner.find("\x01" "10="))
        {
            r.outcome = DecodeResult::Outcome::GARBLED;
            r.garble = Garble::CHECKSUM_NOT_LAST;
            return r;
        }
    }

    // MsgSeqNum and PossDupFlag as read, for a Reject's RefSeqNum and the session layer's sequence rule
    for (std::size_t p = bodyAt; p < bodyEnd;)
    {
        const std::size_t soh = b.find(SOH, p);
        const std::string_view field = b.substr(p, soh - p);
        p = soh + 1;
        if (!r.msgSeqNum && field.starts_with("34="))
        {
            r.msgSeqNum = parseUInt(field.substr(3));
        }
        if (!r.possDup && field.starts_with("43="))
        {
            r.possDup = parseBoolean(field.substr(3));
        }
    }

    Message &m = r.message;
    auto reject = [&](RejectReason reason, int tag, std::string text) -> DecodeResult & {
        r.outcome = DecodeResult::Outcome::REJECT;
        r.reason = reason;
        r.refTagId = tag;
        r.text = std::move(text);
        return r;
    };
    bool unsupported = false;
    bool inBody = false;
    for (std::size_t p = bodyAt; p < bodyEnd;)
    {
        const std::size_t soh = b.find(SOH, p);
        const std::string_view field = b.substr(p, soh - p);
        p = soh + 1;
        const std::size_t eq = field.find('=');
        const int tag = std::string_view::npos == eq ? 0 : parseTag(field.substr(0, eq));
        const std::string_view value = std::string_view::npos == eq ? std::string_view() : field.substr(eq + 1);
        if (0 == m.count_)
        {
            // MsgType: frame() placed 35= first in the body
            if (isStringValue(value))
            {
                r.msgType = value;
            }
            if (value.empty())
            {
                return reject(RejectReason::TAG_WITHOUT_VALUE, 35, "tag 35 (MsgType) without a value");
            }
            const MsgTypeDef *known = dict_.msgType(value);
            if (nullptr == known)
            {
                return reject(RejectReason::INVALID_MSG_TYPE, 35, "invalid MsgType");
            }
            m.msgType_ = value;
            m.def_ = dict_.message(value, options_.direction);
            if (nullptr == m.def_ && Category::SESSION == known->category)
            {
                return reject(RejectReason::INVALID_MSG_TYPE, 35, "unsupported session message type");
            }
            unsupported = nullptr == m.def_;
            m.fields_[m.count_++] = Field{ 35, value, dict_.field(35), 0 };
            continue;
        }
        const FieldDef *def = 0 == tag ? nullptr : dict_.field(tag);
        if (unsupported && (nullptr == def || FieldPlace::HEADER != def->place))
        {
            break; // the end of the header of a message the table does not define for this direction
        }
        if (nullptr == def)
        {
            if (dict_.versionDefines(tag))
            {
                return reject(RejectReason::TAG_NOT_DEFINED_FOR_MESSAGE_TYPE, tag,
                    "tag " + std::to_string(tag) + " not defined for MsgType " + std::string(m.msgType_));
            }
#ifdef GW_NC_FIX_UNKNOWN_TAG_IGNORED
            continue;
#else
            return reject(RejectReason::INVALID_TAG_NUMBER, tag,
                0 == tag ? std::string("invalid tag number") : "invalid tag number " + std::to_string(tag));
#endif
        }
        Field *seen = m.slot(tag);
        if (8 == tag || 9 == tag)
        {
            return reject(RejectReason::TAG_APPEARS_MORE_THAN_ONCE, tag,
                "tag " + tagName(dict_, tag) + " appears more than once");
        }
        if (nullptr != seen)
        {
#ifndef GW_NC_FIX_DUP_TAG_LAST_WINS
            return reject(RejectReason::TAG_APPEARS_MORE_THAN_ONCE, tag,
                "tag " + tagName(dict_, tag) + " appears more than once");
#endif
        }
        const FieldRule *rule = nullptr;
        if (FieldPlace::HEADER == def->place)
        {
            rule = dict_.headerRule(tag);
            if (nullptr == rule)
            {
                return reject(RejectReason::TAG_NOT_DEFINED_FOR_MESSAGE_TYPE, tag,
                    "tag " + tagName(dict_, tag) + " is not taken in the header");
            }
        }
        else
        {
            for (const FieldRule &r : m.def_->body)
            {
                rule = r.tag == tag ? &r : rule;
            }
            if (nullptr == rule)
            {
                return reject(RejectReason::TAG_NOT_DEFINED_FOR_MESSAGE_TYPE, tag,
                    "tag " + tagName(dict_, tag) + " not defined for MsgType " + std::string(m.msgType_));
            }
        }
        Use use = rule->use;
#ifdef GW_NC_FIX_REFUSED_IGNORED
        use = Use::REFUSED == use ? Use::IGNORED : use;
#endif
        if (Use::REFUSED == use)
        {
            return reject(RejectReason::TAG_NOT_DEFINED_FOR_MESSAGE_TYPE, tag,
                "tag " + tagName(dict_, tag) + " is not supported on MsgType " + std::string(m.msgType_));
        }
        if (FieldPlace::HEADER == def->place)
        {
            if (inBody)
            {
                return reject(RejectReason::TAG_OUT_OF_ORDER, tag,
                    "tag " + tagName(dict_, tag) + " out of order: a header tag after the body");
            }
        }
        else
        {
            inBody = true;
        }
        std::int64_t number = 0;
        if (const auto refused = checkValue(*def, value, options_.transport, number))
        {
            const std::string name = tagName(dict_, tag);
            switch (*refused)
            {
            case RejectReason::TAG_WITHOUT_VALUE: return reject(*refused, tag, "tag " + name + " without a value");
            case RejectReason::VALUE_INCORRECT: return reject(*refused, tag, "value incorrect for tag " + name);
            default: return reject(*refused, tag, "incorrect data format for tag " + name);
            }
        }
        if (nullptr != seen)
        {
            *seen = Field{ tag, value, def, number, Use::IGNORED == use }; // only under the last-wins control
            continue;
        }
        if (m.count_ == MAX_FIELDS)
        {
            // unreachable with a table validate() accepts: every stored field is a distinct defined tag
            return reject(RejectReason::TAG_NOT_DEFINED_FOR_MESSAGE_TYPE, tag, "too many fields");
        }
        m.fields_[m.count_++] = Field{ tag, value, def, number, Use::IGNORED == use };
    }
    for (const FieldRule &rule : dict_.header)
    {
        if (rule.required && !m.has(rule.tag))
        {
            return reject(RejectReason::REQUIRED_TAG_MISSING, rule.tag,
                "required tag " + tagName(dict_, rule.tag) + " missing");
        }
    }
    if (unsupported)
    {
        r.outcome = DecodeResult::Outcome::UNSUPPORTED;
        return r;
    }
    for (const FieldRule &rule : m.def_->body)
    {
        if (rule.required && !m.has(rule.tag))
        {
            return reject(RejectReason::REQUIRED_TAG_MISSING, rule.tag,
                "required tag " + tagName(dict_, rule.tag) + " missing");
        }
    }
    r.outcome = DecodeResult::Outcome::MESSAGE;
    return r;
}

}}}
