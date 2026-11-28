#include "ClOrdId.h"

#include <array>

#include "gateway/common/Crypto.h"
#include "gateway/common/Rest.h"

namespace openexchange { namespace gateway { namespace fix {

namespace {

using Bytes = std::array<std::uint8_t, 16>;

Bytes toBytes(const ClientOrderId &id) noexcept
{
    Bytes b{};
    const std::uint64_t parts[2] = { static_cast<std::uint64_t>(id.high), static_cast<std::uint64_t>(id.low) };
    for (int i = 0; i < 16; ++i)
    {
        b[static_cast<std::size_t>(i)] = static_cast<std::uint8_t>(parts[i / 8] >> (56 - 8 * (i % 8)));
    }
    return b;
}

ClientOrderId fromBytes(const std::uint8_t *b) noexcept
{
    std::uint64_t parts[2] = { 0, 0 };
    for (int i = 0; i < 16; ++i)
    {
        parts[i / 8] = (parts[i / 8] << 8) | b[i];
    }
    return ClientOrderId{ static_cast<std::int64_t>(parts[0]), static_cast<std::int64_t>(parts[1]) };
}

bool rfcVariant(const ClientOrderId &id) noexcept
{
    // byte 8 is the top byte of the low half; RFC 9562 variant: its top two bits are 10
    return 0x2 == ((static_cast<std::uint64_t>(id.low) >> 62) & 0x3);
}

bool shortChar(char c) noexcept
{
    return c >= 0x21 && c <= 0x7E;
}

bool lowercaseUuidText(std::string_view text) noexcept
{
    for (std::size_t i = 0; i < text.size(); ++i)
    {
        const char c = text[i];
        if (8 == i || 13 == i || 18 == i || 23 == i)
        {
            if ('-' != c)
            {
                return false;
            }
            continue;
        }
#ifdef GW_NC_FIX_CLORDID_CASE_FOLD
        // test-only control: an uppercase hex digit is taken (and comes back lowercase)
        const bool hexDigit = (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F');
#else
        const bool hexDigit = (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f');
#endif
        if (!hexDigit)
        {
            return false;
        }
    }
    return true;
}

}

std::optional<ParsedClOrdId> parseClOrdId(std::string_view text) noexcept
{
    if (CLORDID_UUID_CHARS == text.size())
    {
        if (!lowercaseUuidText(text))
        {
            return std::nullopt;
        }
        const auto halves = rest::parseUuid(text);
        if (!halves)
        {
            return std::nullopt;
        }
        const ClientOrderId id{ halves->first, halves->second };
        if (!rfcVariant(id))
        {
            return std::nullopt;
        }
        return ParsedClOrdId{ id, ClOrdIdForm::UUID };
    }
    if (text.empty() || text.size() > CLORDID_SHORT_MAX)
    {
        return std::nullopt;
    }
    std::uint8_t b[16] = {};
    for (std::size_t i = 0; i < text.size(); ++i)
    {
        if (!shortChar(text[i]))
        {
            return std::nullopt;
        }
        b[i] = static_cast<std::uint8_t>(text[i]);
    }
    return ParsedClOrdId{ fromBytes(b), ClOrdIdForm::SHORT };
}

std::string renderClOrdId(const ClientOrderId &id)
{
    if (id.none())
    {
        return std::string();
    }
    if (rfcVariant(id))
    {
        return rest::formatUuid(id.high, id.low);
    }
    const Bytes b = toBytes(id);
    std::size_t length = 0;
    while (length < b.size() && 0 != b[length])
    {
        ++length;
    }
    bool shortForm = length >= 1;
    for (std::size_t i = 0; i < b.size() && shortForm; ++i)
    {
        shortForm = i < length ? shortChar(static_cast<char>(b[i])) : 0 == b[i];
    }
    if (shortForm)
    {
        return std::string(reinterpret_cast<const char *>(b.data()), length);
    }
    return rest::formatUuid(id.high, id.low);
}

std::optional<ClientOrderId> newOrderRequestId(std::string_view senderCompId, std::string_view targetCompId,
    std::string_view clOrdId)
{
#ifdef GW_NC_FIX_REST_REQUEST_ID
    // test-only control: the REST Idempotency-Key derivation of the ClOrdID text alone
    (void)senderCompId;
    (void)targetCompId;
    const rest::RequestKey key = rest::parseIdempotencyKey(clOrdId, 1);
    if (rest::KeyStatus::OK != key.status)
    {
        return std::nullopt;
    }
    return ClientOrderId{ key.high, key.low };
#else
    std::string preimage;
    preimage.reserve(16 + senderCompId.size() + targetCompId.size() + clOrdId.size());
    preimage.append("oe-fix/1");
    preimage.push_back('\0');
    preimage.append(senderCompId);
    preimage.push_back('\0');
    preimage.append(targetCompId);
    preimage.push_back('\0');
    preimage.append("D");
    preimage.push_back('\0');
    preimage.append(clOrdId);
    const crypto::Digest d = crypto::sha256(preimage);
    const ClientOrderId id = fromBytes(d.data());
    if (id.none())
    {
        return std::nullopt;
    }
    return id;
#endif
}

}}}
