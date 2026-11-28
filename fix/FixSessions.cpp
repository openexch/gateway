#include "FixSessions.h"

#include <optional>

#include "gateway/common/AuthMaterial.h"
#include "gateway/common/SettingsReader.h"

namespace openexchange { namespace gateway { namespace fix {

namespace {

constexpr const char *LINE_FORM = "v1:<SenderCompID>:<TargetCompID>:<userId>:sha256:<64 lowercase hex>";

bool compIdText(std::string_view v) noexcept
{
    if (v.empty())
    {
        return false;
    }
    for (const char c : v)
    {
        if (c < 0x21 || c > 0x7E || ':' == c)
        {
            return false;
        }
    }
    return true;
}

int lowerHexValue(char c) noexcept
{
    if (c >= '0' && c <= '9')
    {
        return c - '0';
    }
    if (c >= 'a' && c <= 'f')
    {
        return c - 'a' + 10;
    }
    return -1;
}

std::optional<crypto::Digest> digestHex(std::string_view v) noexcept
{
    crypto::Digest d{};
    if (2 * d.size() != v.size())
    {
        return std::nullopt;
    }
    for (std::size_t i = 0; i < d.size(); ++i)
    {
        const int hi = lowerHexValue(v[2 * i]);
        const int lo = lowerHexValue(v[2 * i + 1]);
        if (hi < 0 || lo < 0)
        {
            return std::nullopt;
        }
        d[i] = static_cast<std::uint8_t>((hi << 4) | lo);
    }
    return d;
}

std::vector<std::string_view> splitColons(std::string_view line)
{
    std::vector<std::string_view> fields;
    std::size_t start = 0;
    for (;;)
    {
        const std::size_t colon = line.find(':', start);
        if (std::string_view::npos == colon)
        {
            fields.push_back(line.substr(start));
            return fields;
        }
        fields.push_back(line.substr(start, colon - start));
        start = colon + 1;
    }
}

bool secretForm(std::string_view password)
{
    const std::optional<std::string> bytes = crypto::base64UrlDecode(password);
    return bytes && bytes->size() >= FIX_SECRET_MIN_BYTES;
}

}

const char *nameOf(LogonRefusal r) noexcept
{
    switch (r)
    {
    case LogonRefusal::NONE:
        return "NONE";
    case LogonRefusal::PASSWORD_FORM:
        return "PASSWORD_FORM";
    case LogonRefusal::UNKNOWN_PAIR:
        return "UNKNOWN_PAIR";
    case LogonRefusal::BAD_PASSWORD:
        return "BAD_PASSWORD";
    }
    return "UNKNOWN";
}

const char *logonRefusalText(const LogonCheck &check) noexcept
{
#ifdef GW_NC_FIX_LOGON_TEXT_LEAKS
    // test-only control: the refusal names its cause
    switch (check.cause)
    {
    case LogonRefusal::UNKNOWN_PAIR:
        return "logon refused: unknown CompID pair";
    case LogonRefusal::BAD_PASSWORD:
        return "logon refused: wrong password";
    case LogonRefusal::PASSWORD_FORM:
        return "logon refused: malformed password";
    case LogonRefusal::NONE:
        break;
    }
    return LOGON_REFUSED_TEXT;
#else
    (void)check;
    return LOGON_REFUSED_TEXT;
#endif
}

std::string FixSessionTable::key(std::string_view senderCompId, std::string_view targetCompId)
{
    // 0x00 cannot occur in a CompID (0x21..0x7E), so the key is unambiguous
    std::string k;
    k.reserve(senderCompId.size() + 1 + targetCompId.size());
    k.append(senderCompId);
    k.push_back('\0');
    k.append(targetCompId);
    return k;
}

bool FixSessionTable::add(std::string_view senderCompId, std::string_view targetCompId, Entry entry)
{
#ifdef GW_NC_FIX_SESSIONS_PAIR_LAST_WINS
    // test-only control: a repeated pair replaces the earlier entry
    m_entries[key(senderCompId, targetCompId)] = entry;
    return true;
#else
    return m_entries.emplace(key(senderCompId, targetCompId), entry).second;
#endif
}

const FixSessionTable::Entry *FixSessionTable::find(std::string_view senderCompId, std::string_view targetCompId) const
{
    const auto it = m_entries.find(key(senderCompId, targetCompId));
    return it == m_entries.end() ? nullptr : &it->second;
}

LogonCheck FixSessionTable::checkLogon(std::string_view senderCompId, std::string_view targetCompId,
    std::string_view password) const
{
    LogonCheck out;
    if (!secretForm(password))
    {
        out.cause = LogonRefusal::PASSWORD_FORM;
        return out;
    }
    static const crypto::Digest absent{}; // compared against when the pair is unknown: one code path for both
    const Entry *entry = find(senderCompId, targetCompId);
    const crypto::Digest offered = crypto::sha256(password);
    const bool match =
        crypto::constantTimeEqual(crypto::view(offered), crypto::view(nullptr == entry ? absent : entry->secretSha256));
    if (nullptr == entry)
    {
        out.cause = LogonRefusal::UNKNOWN_PAIR;
        return out;
    }
    if (!match)
    {
        out.cause = LogonRefusal::BAD_PASSWORD;
        return out;
    }
    out.accepted = true;
    out.userId = entry->userId;
    return out;
}

void parseFixSessions(const std::string &text, const std::string &source, FixSessionTable &out,
    std::vector<std::string> &errors)
{
    std::size_t entries = 0;
    forEachCredentialLine(text, [&](int number, const std::string &line) {
        const std::string where = source + " line " + std::to_string(number);
        const std::vector<std::string_view> f = splitColons(line);
        if (6 != f.size())
        {
            errors.push_back(where + ": expected " + LINE_FORM + " (six fields)");
            return;
        }
        if ("v1" != f[0])
        {
            errors.push_back(where + ": the format version must be v1");
            return;
        }
        if (!compIdText(f[1]) || !compIdText(f[2]))
        {
            errors.push_back(where + ": SenderCompID and TargetCompID must be 1 or more characters 0x21..0x7E without ':'");
            return;
        }
        std::int64_t userId = 0;
        if (!parsePositiveDecimal(std::string(f[3]), userId))
        {
            errors.push_back(where + ": the userId must be a positive integer");
            return;
        }
        if ("sha256" != f[4])
        {
            errors.push_back(where + ": the credential kind must be sha256 (the only kind this build reads)");
            return;
        }
        const std::optional<crypto::Digest> digest = digestHex(f[5]);
        if (!digest)
        {
            errors.push_back(where + ": the sha256 value must be 64 lowercase hex digits");
            return;
        }
        if (const FixSessionTable::Entry *first = out.find(f[1], f[2]))
        {
#ifndef GW_NC_FIX_SESSIONS_PAIR_LAST_WINS
            errors.push_back(where + ": the CompID pair is listed twice (first on line " + std::to_string(first->line) +
                ")");
            return;
#else
            (void)first;
#endif
        }
        out.add(f[1], f[2], FixSessionTable::Entry{ userId, *digest, number });
        ++entries;
    });
    if (0 == entries && 0 == out.size())
    {
        errors.push_back(source + " holds no session entry");
    }
}

FixSessionTable loadFixSessions(const std::string &path, std::vector<std::string> &errors)
{
    FixSessionTable table;
    std::string text;
    std::string why;
    if (!readCredentialFile(path, text, why))
    {
        errors.push_back("FIX_SESSIONS_FILE: cannot read " + path + ": " + why);
        return table;
    }
    parseFixSessions(text, "FIX_SESSIONS_FILE " + path, table, errors);
    return table;
}

}}}
