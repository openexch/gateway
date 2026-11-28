#include "FixValues.h"

#include <limits>

#include "gateway/common/Rest.h"

namespace openexchange { namespace gateway { namespace fix {

namespace {

constexpr std::int64_t MS_PER_DAY = 86'400'000;

// days since 1970-01-01 of a proleptic Gregorian date (H. Hinnant's days_from_civil)
std::int64_t daysFromCivil(std::int64_t y, unsigned m, unsigned d) noexcept
{
    y -= m <= 2 ? 1 : 0;
    const std::int64_t era = (y >= 0 ? y : y - 399) / 400;
    const unsigned yoe = static_cast<unsigned>(y - era * 400);
    const unsigned doy = (153 * (m + (m > 2 ? -3 : 9)) + 2) / 5 + d - 1;
    const unsigned doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    return era * 146097 + static_cast<std::int64_t>(doe) - 719468;
}

void civilFromDays(std::int64_t z, std::int64_t &y, unsigned &m, unsigned &d) noexcept
{
    z += 719468;
    const std::int64_t era = (z >= 0 ? z : z - 146096) / 146097;
    const unsigned doe = static_cast<unsigned>(z - era * 146097);
    const unsigned yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    const unsigned doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    const unsigned mp = (5 * doy + 2) / 153;
    d = doy - (153 * mp + 2) / 5 + 1;
    m = mp < 10 ? mp + 3 : mp - 9;
    y = static_cast<std::int64_t>(yoe) + era * 400 + (m <= 2 ? 1 : 0);
}

bool leap(std::int64_t y) noexcept
{
    return 0 == y % 4 && (0 != y % 100 || 0 == y % 400);
}

unsigned daysIn(std::int64_t y, unsigned m) noexcept
{
    static constexpr unsigned DAYS[] = { 31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31 };
    return 2 == m && leap(y) ? 29 : DAYS[m - 1];
}

// `n` digits at `p` of `v`; -1 when one is not a digit
int digits(std::string_view v, std::size_t p, std::size_t n) noexcept
{
    int out = 0;
    for (std::size_t i = p; i < p + n; ++i)
    {
        if (v[i] < '0' || v[i] > '9')
        {
            return -1;
        }
        out = out * 10 + (v[i] - '0');
    }
    return out;
}

void appendPadded(std::string &out, unsigned v, int width)
{
    char buf[8];
    for (int i = width - 1; i >= 0; --i)
    {
        buf[i] = static_cast<char>('0' + v % 10);
        v /= 10;
    }
    out.append(buf, static_cast<std::size_t>(width));
}

}

bool isStringValue(std::string_view v) noexcept
{
    if (v.empty())
    {
        return false;
    }
    for (const char c : v)
    {
        const unsigned char u = static_cast<unsigned char>(c);
        if (u < 0x20 || u > 0x7E)
        {
            return false;
        }
    }
    return true;
}

bool isCharValue(char c) noexcept
{
    const unsigned char u = static_cast<unsigned char>(c);
    return u >= 0x21 && u <= 0x7E;
}

std::optional<std::int64_t> parseUInt(std::string_view v) noexcept
{
    if (v.empty())
    {
        return std::nullopt;
    }
    constexpr std::uint64_t max = static_cast<std::uint64_t>(std::numeric_limits<std::int64_t>::max());
    std::uint64_t out = 0;
    for (const char c : v)
    {
        if (c < '0' || c > '9')
        {
            return std::nullopt;
        }
        const std::uint64_t d = static_cast<std::uint64_t>(c - '0');
        if (out > (max - d) / 10)
        {
            return std::nullopt;
        }
        out = out * 10 + d;
    }
    return static_cast<std::int64_t>(out);
}

std::optional<std::int64_t> parseDecimal(std::string_view v)
{
    return rest::parseMoney(v);
}

std::optional<bool> parseBoolean(std::string_view v) noexcept
{
    if ("Y" == v)
    {
        return true;
    }
    if ("N" == v)
    {
        return false;
    }
    return std::nullopt;
}

std::optional<std::int64_t> parseUtcTimestamp(std::string_view v) noexcept
{
    // YYYYMMDD-HH:MM:SS[.sss]
    // 0       8 9  12 15 17
    if (17 != v.size() && 21 != v.size())
    {
        return std::nullopt;
    }
    if ('-' != v[8] || ':' != v[11] || ':' != v[14] || (21 == v.size() && '.' != v[17]))
    {
        return std::nullopt;
    }
    const int year = digits(v, 0, 4);
    const int month = digits(v, 4, 2);
    const int day = digits(v, 6, 2);
    const int hour = digits(v, 9, 2);
    const int minute = digits(v, 12, 2);
    const int second = digits(v, 15, 2);
    const int millis = 21 == v.size() ? digits(v, 18, 3) : 0;
    if (year < 0 || month < 1 || month > 12 || day < 1 || hour < 0 || hour > 23 || minute < 0 || minute > 59 ||
        second < 0 || second > 60 || millis < 0)
    {
        return std::nullopt;
    }
    if (static_cast<unsigned>(day) > daysIn(year, static_cast<unsigned>(month)))
    {
        return std::nullopt;
    }
    const std::int64_t days = daysFromCivil(year, static_cast<unsigned>(month), static_cast<unsigned>(day));
    if (60 == second)
    {
        // a leap second: the last millisecond of its minute (the epoch count has no second 60)
        return days * MS_PER_DAY + ((hour * 60 + minute) * 60 + 59) * std::int64_t{ 1000 } + 999;
    }
    return days * MS_PER_DAY + ((hour * 60 + minute) * 60 + second) * std::int64_t{ 1000 } + millis;
}

bool appendDecimal(std::string &out, std::int64_t units)
{
    if (units < 0)
    {
        return false;
    }
    out += rest::formatMoney(units);
    return true;
}

bool appendUInt(std::string &out, std::int64_t v)
{
    if (v < 0)
    {
        return false;
    }
    out += std::to_string(v);
    return true;
}

bool appendUtcTimestamp(std::string &out, std::int64_t epochMs)
{
    if (epochMs < 0)
    {
        return false;
    }
    const std::int64_t days = epochMs / MS_PER_DAY;
    std::int64_t rest = epochMs % MS_PER_DAY;
    std::int64_t y = 0;
    unsigned m = 0;
    unsigned d = 0;
    civilFromDays(days, y, m, d);
    if (y > 9999)
    {
        return false;
    }
    const unsigned millis = static_cast<unsigned>(rest % 1000);
    rest /= 1000;
    const unsigned second = static_cast<unsigned>(rest % 60);
    rest /= 60;
    const unsigned minute = static_cast<unsigned>(rest % 60);
    const unsigned hour = static_cast<unsigned>(rest / 60);
    appendPadded(out, static_cast<unsigned>(y), 4);
    appendPadded(out, m, 2);
    appendPadded(out, d, 2);
    out += '-';
    appendPadded(out, hour, 2);
    out += ':';
    appendPadded(out, minute, 2);
    out += ':';
    appendPadded(out, second, 2);
    out += '.';
    appendPadded(out, millis, 3);
    return true;
}

unsigned checksum(std::string_view bytes) noexcept
{
    unsigned sum = 0;
    for (const char c : bytes)
    {
        sum += static_cast<unsigned char>(c);
    }
    return sum % 256;
}

}}}
