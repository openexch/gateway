#ifndef GATEWAY_FIX_FIX_VALUES_H
#define GATEWAY_FIX_FIX_VALUES_H

#include <cstdint>
#include <optional>
#include <string>
#include <string_view>

// FixValues - the value forms of the FIX codec, in and out. No floating point anywhere.
//
// Decimal (every price and quantity): read with the REST money rule (rest::parseMoney: digits, an optional point
// followed by 1 to 8 digits, no sign, no exponent, no leading point, at most INT64_MAX in 10^-8 units) and written by
// the one outbound formatter (rest::formatMoney on a value that is not negative): the exact value in 10^-8 units, no
// sign, no exponent, trailing fraction zeros removed and no trailing point ("0", "12.5", "0.00000001").
//
// UTCTimestamp: YYYYMMDD-HH:MM:SS or YYYYMMDD-HH:MM:SS.sss (the two FIX 4.4 forms), read to milliseconds since the
// Unix epoch with every calendar field checked (month 01-12, the day inside its month with leap years, hour 00-23,
// minute 00-59, second 00-60). A leap second (60, any milliseconds) reads as the last millisecond of its minute
// (HH:MM:59.999), since the epoch count has no second 60. Written always with milliseconds, years 0000 to 9999, and
// never with second 60.

namespace openexchange { namespace gateway { namespace fix {

inline constexpr char SOH = '\x01';

// 1+ characters, each 0x20..0x7E
bool isStringValue(std::string_view v) noexcept;
// one character 0x21..0x7E
bool isCharValue(char c) noexcept;

// 1+ decimal digits (leading zeros allowed), no sign, at most INT64_MAX
std::optional<std::int64_t> parseUInt(std::string_view v) noexcept;
std::optional<std::int64_t> parseDecimal(std::string_view v);
std::optional<bool> parseBoolean(std::string_view v) noexcept;
std::optional<std::int64_t> parseUtcTimestamp(std::string_view v) noexcept;

// Appends to `out`; false (and nothing appended) for a negative value.
bool appendDecimal(std::string &out, std::int64_t units);
bool appendUInt(std::string &out, std::int64_t v);
// Appends YYYYMMDD-HH:MM:SS.sss; false (and nothing appended) for a negative value or a year above 9999.
bool appendUtcTimestamp(std::string &out, std::int64_t epochMs);

// The FIX CheckSum: the byte sum of `bytes` modulo 256. It guards framing only.
unsigned checksum(std::string_view bytes) noexcept;

}}}

#endif
