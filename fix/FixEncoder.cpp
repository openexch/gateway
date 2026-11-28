#include "FixEncoder.h"

#include "FixValues.h"

namespace openexchange { namespace gateway { namespace fix {

namespace {

bool listed(const FieldDef &def, std::string_view formatted)
{
    if (def.values.empty())
    {
        return true;
    }
    for (const std::string_view v : def.values)
    {
        if (FieldType::UINT == def.type ? parseUInt(v) == parseUInt(formatted) : v == formatted)
        {
            return true;
        }
    }
    return false;
}

void appendTag(std::string &out, int tag)
{
    out += std::to_string(tag);
    out += '=';
}

}

const char *nameOf(EncodeError e) noexcept
{
    switch (e)
    {
    case EncodeError::NONE: return "NONE";
    case EncodeError::NO_DEFINITION: return "NO_DEFINITION";
    case EncodeError::TAG_NOT_DEFINED: return "TAG_NOT_DEFINED";
    case EncodeError::WRONG_TYPE: return "WRONG_TYPE";
    case EncodeError::SET_TWICE: return "SET_TWICE";
    case EncodeError::BAD_VALUE: return "BAD_VALUE";
    case EncodeError::VALUE_NOT_LISTED: return "VALUE_NOT_LISTED";
    case EncodeError::REQUIRED_MISSING: return "REQUIRED_MISSING";
    case EncodeError::BAD_HEADER: return "BAD_HEADER";
    case EncodeError::OVERSIZED: return "OVERSIZED";
    }
    return "?";
}

OutMessage::OutMessage(const Dictionary &dictionary, std::string_view msgType)
    : dict_(dictionary), msgType_(msgType), def_(dictionary.message(msgType, Direction::OUT))
{
    if (nullptr == def_)
    {
        fail(EncodeError::NO_DEFINITION, 0);
    }
    values_.reserve(256);
}

void OutMessage::fail(EncodeError e, int tag) noexcept
{
    if (EncodeError::NONE == error_)
    {
        error_ = e;
        errorTag_ = tag;
    }
}

OutMessage::Slot *OutMessage::slotFor(int tag, FieldType type)
{
    if (EncodeError::NONE != error_)
    {
        return nullptr;
    }
    for (std::size_t i = 0; i < def_->body.size(); ++i)
    {
        if (def_->body[i].tag != tag || Use::USED != def_->body[i].use)
        {
            continue;
        }
        const FieldDef *f = dict_.field(tag);
        const bool asText = FieldType::STRING == type;
        const bool fits = f->type == type ||
            (asText && (FieldType::MULTIPLE_VALUE_STRING == f->type || FieldType::CHAR == f->type));
        if (!fits)
        {
            fail(EncodeError::WRONG_TYPE, tag);
            return nullptr;
        }
        if (slots_[i].set)
        {
            fail(EncodeError::SET_TWICE, tag);
            return nullptr;
        }
        return &slots_[i];
    }
    fail(EncodeError::TAG_NOT_DEFINED, tag);
    return nullptr;
}

void OutMessage::store(Slot &slot, const std::string &formatted)
{
    slot.offset = values_.size();
    slot.length = formatted.size();
    slot.set = true;
    values_ += formatted;
}

OutMessage &OutMessage::text(int tag, std::string_view value)
{
    Slot *slot = slotFor(tag, FieldType::STRING);
    if (nullptr == slot)
    {
        return *this;
    }
    const FieldDef &f = *dict_.field(tag);
    const bool ok = FieldType::CHAR == f.type ? 1 == value.size() && isCharValue(value[0]) : isStringValue(value);
    if (!ok)
    {
        fail(EncodeError::BAD_VALUE, tag);
        return *this;
    }
    if (!listed(f, value))
    {
        fail(EncodeError::VALUE_NOT_LISTED, tag);
        return *this;
    }
    store(*slot, std::string(value));
    return *this;
}

OutMessage &OutMessage::decimal(int tag, std::int64_t units)
{
    Slot *slot = slotFor(tag, FieldType::DECIMAL);
    if (nullptr == slot)
    {
        return *this;
    }
    std::string v;
    if (!appendDecimal(v, units))
    {
        fail(EncodeError::BAD_VALUE, tag);
        return *this;
    }
    store(*slot, v);
    return *this;
}

OutMessage &OutMessage::number(int tag, std::int64_t value)
{
    Slot *slot = slotFor(tag, FieldType::UINT);
    if (nullptr == slot)
    {
        return *this;
    }
    std::string v;
    if (!appendUInt(v, value))
    {
        fail(EncodeError::BAD_VALUE, tag);
        return *this;
    }
    if (!listed(*dict_.field(tag), v))
    {
        fail(EncodeError::VALUE_NOT_LISTED, tag);
        return *this;
    }
    store(*slot, v);
    return *this;
}

OutMessage &OutMessage::timestamp(int tag, std::int64_t epochMs)
{
    Slot *slot = slotFor(tag, FieldType::UTC_TIMESTAMP);
    if (nullptr == slot)
    {
        return *this;
    }
    std::string v;
    if (!appendUtcTimestamp(v, epochMs))
    {
        fail(EncodeError::BAD_VALUE, tag);
        return *this;
    }
    store(*slot, v);
    return *this;
}

OutMessage &OutMessage::flag(int tag, bool value)
{
    Slot *slot = slotFor(tag, FieldType::BOOLEAN);
    if (nullptr == slot)
    {
        return *this;
    }
    store(*slot, value ? "Y" : "N");
    return *this;
}

EncodeError OutMessage::encode(const OutHeader &header, std::size_t maxMessageBytes, std::string &out) const
{
    out.clear();
    if (EncodeError::NONE != error_)
    {
        return error_;
    }
    for (std::size_t i = 0; i < def_->body.size(); ++i)
    {
        if (def_->body[i].required && !slots_[i].set)
        {
            return EncodeError::REQUIRED_MISSING;
        }
    }
    if (!isStringValue(header.senderCompId) || !isStringValue(header.targetCompId) || header.msgSeqNum < 1 ||
        header.possDup != header.origSendingTimeMs.has_value())
    {
        return EncodeError::BAD_HEADER;
    }
    std::string body;
    body.reserve(128 + values_.size() + 8 * def_->body.size());
    appendTag(body, 35);
    body += msgType_;
    body += SOH;
    for (const FieldRule &rule : dict_.header)
    {
        if (Use::USED != rule.use)
        {
            continue;
        }
        switch (rule.tag)
        {
        case 49:
            appendTag(body, 49);
            body += header.senderCompId;
            break;
        case 56:
            appendTag(body, 56);
            body += header.targetCompId;
            break;
        case 34:
            appendTag(body, 34);
            appendUInt(body, header.msgSeqNum);
            break;
        case 43:
            if (!header.possDup)
            {
                continue;
            }
            appendTag(body, 43);
            body += 'Y';
            break;
        case 52:
            appendTag(body, 52);
            if (!appendUtcTimestamp(body, header.sendingTimeMs))
            {
                out.clear();
                return EncodeError::BAD_HEADER;
            }
            break;
        case 122:
            if (!header.origSendingTimeMs)
            {
                continue;
            }
            appendTag(body, 122);
            if (!appendUtcTimestamp(body, *header.origSendingTimeMs))
            {
                out.clear();
                return EncodeError::BAD_HEADER;
            }
            break;
        default:
            // a header tag the encoder has no source for: a table this encoder cannot write
            return EncodeError::BAD_HEADER;
        }
        body += SOH;
    }
    for (std::size_t i = 0; i < def_->body.size(); ++i)
    {
        if (!slots_[i].set)
        {
            continue;
        }
        appendTag(body, def_->body[i].tag);
        body.append(values_, slots_[i].offset, slots_[i].length);
        body += SOH;
    }
    out.reserve(32 + body.size());
    out += "8=";
    out += dict_.beginString;
    out += SOH;
    out += "9=";
    out += std::to_string(body.size());
    out += SOH;
    out += body;
    const unsigned sum = checksum(out);
    out += "10=";
    out += static_cast<char>('0' + sum / 100);
    out += static_cast<char>('0' + sum / 10 % 10);
    out += static_cast<char>('0' + sum % 10);
    out += SOH;
    if (out.size() > maxMessageBytes)
    {
        out.clear();
        return EncodeError::OVERSIZED;
    }
    return EncodeError::NONE;
}

}}}
