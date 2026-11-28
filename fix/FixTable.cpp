#include "FixTable.h"

#include <algorithm>

#include "FixValues.h"

namespace openexchange { namespace gateway { namespace fix {

const char *nameOf(FieldType t) noexcept
{
    switch (t)
    {
    case FieldType::STRING: return "String";
    case FieldType::CHAR: return "char";
    case FieldType::BOOLEAN: return "Boolean";
    case FieldType::UINT: return "int";
    case FieldType::DECIMAL: return "decimal";
    case FieldType::UTC_TIMESTAMP: return "UTCTimestamp";
    case FieldType::MULTIPLE_VALUE_STRING: return "MultipleValueString";
    case FieldType::NUM_IN_GROUP: return "NumInGroup";
    case FieldType::DATA: return "data";
    case FieldType::LOCAL_MKT_DATE: return "LocalMktDate";
    case FieldType::FLOAT: return "float";
    }
    return "?";
}

const char *nameOf(Use u) noexcept
{
    switch (u)
    {
    case Use::USED: return "USED";
    case Use::IGNORED: return "IGNORED";
    case Use::REFUSED: return "REFUSED";
    }
    return "?";
}

bool Dictionary::versionDefines(int tag) const noexcept
{
    return tag >= 1 && tag <= lastVersionTag && !std::binary_search(unassignedTags.begin(), unassignedTags.end(), tag);
}

const FieldDef *Dictionary::field(int tag) const noexcept
{
    const auto it = std::lower_bound(fields.begin(), fields.end(), tag,
        [](const FieldDef &f, int t) { return f.tag < t; });
    return it != fields.end() && it->tag == tag ? &*it : nullptr;
}

const MsgTypeDef *Dictionary::msgType(std::string_view value) const noexcept
{
    for (const MsgTypeDef &m : msgTypes)
    {
        if (m.msgType == value)
        {
            return &m;
        }
    }
    return nullptr;
}

const MessageDef *Dictionary::message(std::string_view type, Direction direction) const noexcept
{
    for (const MessageDef &m : messages)
    {
        if (m.msgType == type && covers(m.direction, direction))
        {
            return &m;
        }
    }
    return nullptr;
}

const FieldRule *Dictionary::headerRule(int tag) const noexcept
{
    for (const FieldRule &r : header)
    {
        if (r.tag == tag)
        {
            return &r;
        }
    }
    return nullptr;
}

std::vector<std::string> validate(const Dictionary &d)
{
    std::vector<std::string> problems;
    auto problem = [&](std::string text) { problems.push_back(std::move(text)); };
    if (d.beginString.empty())
    {
        problem("no BeginString");
    }
    for (std::size_t i = 0; i < d.fields.size(); ++i)
    {
        const FieldDef &f = d.fields[i];
        const std::string at = "tag " + std::to_string(f.tag);
        if (f.tag <= 0)
        {
            problem(at + ": not a positive tag number");
        }
        if (i > 0 && d.fields[i - 1].tag >= f.tag)
        {
            problem(at + ": fields not sorted by tag, or the tag listed twice");
        }
        if (f.name.empty())
        {
            problem(at + ": no name");
        }
        if (f.tag < 9000 && !d.versionDefines(f.tag))
        {
            problem(at + ": not a tag of the version (1.." + std::to_string(d.lastVersionTag) +
                " less the unassigned)");
        }
        if (!f.values.empty())
        {
            const bool listable = FieldType::CHAR == f.type || FieldType::UINT == f.type ||
                FieldType::STRING == f.type || FieldType::MULTIPLE_VALUE_STRING == f.type ||
                FieldType::BOOLEAN == f.type;
            if (!listable)
            {
                problem(at + ": a value list on a " + nameOf(f.type) + " tag");
            }
            for (const std::string_view v : f.values)
            {
                const bool ok = FieldType::CHAR == f.type ? 1 == v.size() && isCharValue(v[0])
                    : FieldType::UINT == f.type        ? parseUInt(v).has_value()
                    : FieldType::BOOLEAN == f.type     ? parseBoolean(v).has_value()
                                                       : isStringValue(v);
                if (!ok)
                {
                    problem(at + ": listed value '" + std::string(v) + "' is not a " + nameOf(f.type));
                }
            }
        }
    }
    for (const int fixed : { 8, 9, 35 })
    {
        const FieldDef *f = d.field(fixed);
        if (nullptr == f || FieldPlace::HEADER != f->place)
        {
            problem("tag " + std::to_string(fixed) + " is not a header field of the table");
        }
        if (nullptr != d.headerRule(fixed))
        {
            problem("tag " + std::to_string(fixed) + " is in the header list (it is written before it)");
        }
    }
    {
        const FieldDef *f = d.field(10);
        if (nullptr == f || FieldPlace::TRAILER != f->place)
        {
            problem("tag 10 is not a trailer field of the table");
        }
    }
    auto checkRules = [&](std::span<const FieldRule> rules, FieldPlace place, const std::string &where) {
        for (std::size_t i = 0; i < rules.size(); ++i)
        {
            const FieldRule &r = rules[i];
            const std::string at = where + " tag " + std::to_string(r.tag);
            const FieldDef *f = d.field(r.tag);
            if (nullptr == f)
            {
                problem(at + ": not in the field list");
                continue;
            }
            if (f->place != place)
            {
                problem(at + ": a field of another place");
            }
            if (Use::REFUSED != r.use && (FieldType::NUM_IN_GROUP == f->type || FieldType::DATA == f->type ||
                FieldType::LOCAL_MKT_DATE == f->type || FieldType::FLOAT == f->type))
            {
                problem(at + ": a " + std::string(nameOf(f->type)) + " field, which the codec does not take");
            }
            if (r.required && Use::USED != r.use)
            {
                problem(at + ": required but " + nameOf(r.use));
            }
            for (std::size_t j = 0; j < i; ++j)
            {
                if (rules[j].tag == r.tag)
                {
                    problem(at + ": listed twice");
                }
            }
        }
    };
    checkRules(d.header, FieldPlace::HEADER, "header");
    for (std::size_t i = 0; i < d.messages.size(); ++i)
    {
        const MessageDef &m = d.messages[i];
        const std::string where = "message " + std::string(m.msgType);
        checkRules(m.body, FieldPlace::BODY, where);
        if (nullptr == d.msgType(m.msgType))
        {
            problem(where + ": the MsgType is not in the MsgType list");
        }
        for (std::size_t j = 0; j < i; ++j)
        {
            const MessageDef &o = d.messages[j];
            if (o.msgType == m.msgType &&
                0 != (static_cast<unsigned>(o.direction) & static_cast<unsigned>(m.direction)))
            {
                problem(where + ": defined twice for one direction");
            }
        }
        std::size_t kept = 4;
        for (const FieldRule &r : d.header)
        {
            kept += Use::REFUSED != r.use ? 1 : 0;
        }
        for (const FieldRule &r : m.body)
        {
            kept += Use::REFUSED != r.use ? 1 : 0;
        }
        if (kept > MAX_FIELDS)
        {
            problem(where + ": more fields than MAX_FIELDS");
        }
    }
    for (std::size_t i = 1; i < d.unassignedTags.size(); ++i)
    {
        if (d.unassignedTags[i - 1] >= d.unassignedTags[i])
        {
            problem("unassigned tags not sorted");
        }
    }
    for (std::size_t i = 0; i < d.msgTypes.size(); ++i)
    {
        const MsgTypeDef &m = d.msgTypes[i];
        if (!isStringValue(m.msgType))
        {
            problem("MsgType '" + std::string(m.msgType) + "' is not a String value");
        }
        for (std::size_t j = 0; j < i; ++j)
        {
            if (d.msgTypes[j].msgType == m.msgType)
            {
                problem("MsgType " + std::string(m.msgType) + " listed twice");
            }
        }
    }
    return problems;
}

}}}
