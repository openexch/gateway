#include "gateway/common/Rest.h"

#include <cstring>
#include <limits>

#include "gateway/common/Api.h"
#include "gateway/common/Crypto.h"

namespace openexchange { namespace gateway { namespace rest {

namespace {

int hexValue(char h)
{
    if (h >= '0' && h <= '9')
    {
        return h - '0';
    }
    const char l = static_cast<char>(h | 0x20);
    return l >= 'a' && l <= 'f' ? l - 'a' + 10 : -1;
}

std::int64_t bigEndian64(const std::uint8_t *b)
{
    std::uint64_t v = 0;
    for (int i = 0; i < 8; ++i)
    {
        v = (v << 8) | b[i];
    }
    return static_cast<std::int64_t>(v);
}

std::string idText(std::int64_t v)
{
    return api::quote(std::to_string(v));
}

std::string moneyText(std::int64_t v)
{
    return api::quote(formatMoney(v));
}

}

std::optional<std::int64_t> parseMoney(std::string_view text)
{
    const std::size_t dot = text.find('.');
    const std::string_view whole = text.substr(0, dot);
    const std::string_view frac = std::string_view::npos == dot ? std::string_view() : text.substr(dot + 1);
    if (whole.empty() || (std::string_view::npos != dot && (frac.empty() || frac.size() > 8)))
    {
        return std::nullopt;
    }
    constexpr std::uint64_t max = static_cast<std::uint64_t>(std::numeric_limits<std::int64_t>::max());
    std::uint64_t units = 0;
    for (const char c : whole)
    {
        if (c < '0' || c > '9')
        {
            return std::nullopt;
        }
        const std::uint64_t d = static_cast<std::uint64_t>(c - '0');
        if (units > (max - d) / 10)
        {
            return std::nullopt;
        }
        units = units * 10 + d;
    }
    for (std::size_t i = 0; i < 8; ++i)
    {
        std::uint64_t d = 0;
        if (i < frac.size())
        {
            const char c = frac[i];
            if (c < '0' || c > '9')
            {
                return std::nullopt;
            }
            d = static_cast<std::uint64_t>(c - '0');
        }
        if (units > (max - d) / 10)
        {
            return std::nullopt;
        }
        units = units * 10 + d;
    }
    return static_cast<std::int64_t>(units);
}

std::string formatMoney(std::int64_t units)
{
    const bool negative = units < 0;
    // the magnitude as unsigned (INT64_MIN included)
    const std::uint64_t magnitude = negative ? 0 - static_cast<std::uint64_t>(units) : static_cast<std::uint64_t>(units);
    const std::uint64_t whole = magnitude / static_cast<std::uint64_t>(SCALE);
    std::uint64_t frac = magnitude % static_cast<std::uint64_t>(SCALE);
    std::string out = (negative ? "-" : "") + std::to_string(whole);
    if (0 != frac)
    {
        std::string digits = std::to_string(frac);
        digits.insert(0, 8 - digits.size(), '0');
        while (!digits.empty() && '0' == digits.back())
        {
            digits.pop_back();
        }
        out += "." + digits;
    }
    return out;
}

std::optional<std::pair<std::int64_t, std::int64_t>> parseUuid(std::string_view text)
{
    if (36 != text.size())
    {
        return std::nullopt;
    }
    std::uint64_t parts[2] = { 0, 0 };
    int nibble = 0;
    for (std::size_t i = 0; i < text.size(); ++i)
    {
        if (8 == i || 13 == i || 18 == i || 23 == i)
        {
            if ('-' != text[i])
            {
                return std::nullopt;
            }
            continue;
        }
        const int v = hexValue(text[i]);
        if (v < 0)
        {
            return std::nullopt;
        }
        std::uint64_t &p = parts[nibble / 16];
        p = (p << 4) | static_cast<std::uint64_t>(v);
        ++nibble;
    }
    return std::make_pair(static_cast<std::int64_t>(parts[0]), static_cast<std::int64_t>(parts[1]));
}

std::string formatUuid(std::int64_t high, std::int64_t low)
{
    static const char *digits = "0123456789abcdef";
    std::string out;
    const std::uint64_t parts[2] = { static_cast<std::uint64_t>(high), static_cast<std::uint64_t>(low) };
    for (int n = 0; n < 32; ++n)
    {
        if (8 == n || 12 == n || 16 == n || 20 == n)
        {
            out += '-';
        }
        const std::uint64_t p = parts[n / 16];
        out += digits[(p >> (60 - 4 * (n % 16))) & 0xF];
    }
    return out;
}

RequestKey parseIdempotencyKey(std::optional<std::string_view> header, std::size_t count)
{
    RequestKey k;
    if (0 == count || !header)
    {
        k.status = KeyStatus::MISSING;
        return k;
    }
    if (count > 1)
    {
        k.status = KeyStatus::INVALID;
        return k;
    }
    const std::string_view text = *header;
    if (const auto uuid = parseUuid(text))
    {
        k.high = uuid->first;
        k.low = uuid->second;
    }
    else
    {
        if (text.empty() || text.size() > 64)
        {
            k.status = KeyStatus::INVALID;
            return k;
        }
        for (const char c : text)
        {
            if (c < 0x21 || c > 0x7E)
            {
                k.status = KeyStatus::INVALID;
                return k;
            }
        }
        const crypto::Digest d = crypto::sha256(text);
        k.high = bigEndian64(d.data());
        k.low = bigEndian64(d.data() + 8);
    }
    k.status = 0 == k.high && 0 == k.low ? KeyStatus::NIL : KeyStatus::OK;
    return k;
}

void fundingRequestId(std::int64_t userId, std::int32_t assetId, std::int64_t &high, std::int64_t &low)
{
    std::string input = "oe-gateway/register-funding/v1";
    for (int i = 7; i >= 0; --i)
    {
        input += static_cast<char>((static_cast<std::uint64_t>(userId) >> (8 * i)) & 0xFF);
    }
    for (int i = 3; i >= 0; --i)
    {
        input += static_cast<char>((static_cast<std::uint32_t>(assetId) >> (8 * i)) & 0xFF);
    }
    const crypto::Digest d = crypto::sha256(input);
    high = bigEndian64(d.data());
    low = bigEndian64(d.data() + 8);
}

std::optional<money::Side::Value> parseSide(std::string_view n)
{
    if ("BUY" == n)
    {
        return money::Side::BUY;
    }
    if ("SELL" == n)
    {
        return money::Side::SELL;
    }
    return std::nullopt;
}

std::optional<money::OrderType::Value> parseOrderType(std::string_view n)
{
    for (const money::OrderType::Value v : { money::OrderType::LIMIT, money::OrderType::MARKET,
             money::OrderType::LIMIT_MAKER, money::OrderType::STOP_LOSS, money::OrderType::STOP_LIMIT,
             money::OrderType::TRAILING_STOP, money::OrderType::ICEBERG })
    {
        if (n == money::OrderType::c_str(v))
        {
            return v;
        }
    }
    return std::nullopt;
}

std::optional<money::TimeInForce::Value> parseTimeInForce(std::string_view n)
{
    for (const money::TimeInForce::Value v :
        { money::TimeInForce::GTC, money::TimeInForce::IOC, money::TimeInForce::FOK, money::TimeInForce::GTD })
    {
        if (n == money::TimeInForce::c_str(v))
        {
            return v;
        }
    }
    return std::nullopt;
}

const char *nameOf(money::Side::Value v)
{
    return money::Side::c_str(v);
}
const char *nameOf(money::OrderType::Value v)
{
    return money::OrderType::c_str(v);
}
const char *nameOf(money::TimeInForce::Value v)
{
    return money::TimeInForce::c_str(v);
}
const char *nameOf(money::OrderStatus::Value v)
{
    return money::OrderStatus::c_str(v);
}

bool priceLess(money::OrderType::Value t)
{
    return money::OrderType::MARKET == t || money::OrderType::STOP_LOSS == t || money::OrderType::TRAILING_STOP == t;
}

std::string createShapeProblem(const wire::CreateOrder &c)
{
    if (c.quantity <= 0)
    {
        return "quantity must be positive";
    }
    if (priceLess(c.orderType))
    {
        if (0 != c.price)
        {
            return std::string("price is not part of a ") + nameOf(c.orderType) + " order";
        }
    }
    else
    {
        if (c.price <= 0)
        {
            return std::string("price is required and positive for a ") + nameOf(c.orderType) + " order";
        }
        if (0 != c.budget)
        {
            return std::string("budget is only part of a MARKET, STOP_LOSS or TRAILING_STOP order");
        }
    }
    const bool stop = money::OrderType::STOP_LOSS == c.orderType || money::OrderType::STOP_LIMIT == c.orderType;
    const bool trailing = money::OrderType::TRAILING_STOP == c.orderType;
    const bool iceberg = money::OrderType::ICEBERG == c.orderType;
    if (stop != (0 != c.stopPrice))
    {
        return stop ? "stopPrice is required and positive for a stop order" : "stopPrice is only part of a STOP_LOSS or STOP_LIMIT order";
    }
    if (trailing != (0 != c.trailingDelta))
    {
        return trailing ? "trailingDelta is required and positive for a TRAILING_STOP order"
                        : "trailingDelta is only part of a TRAILING_STOP order";
    }
    if (iceberg != (0 != c.displayQty))
    {
        return iceberg ? "displayQuantity is required and positive for an ICEBERG order"
                       : "displayQuantity is only part of an ICEBERG order";
    }
    if (iceberg && c.displayQty >= c.quantity)
    {
        return "displayQuantity must be below quantity";
    }
    if (money::TimeInForce::GTD != c.timeInForce)
    {
        if (0 != c.expiresAtUs)
        {
            return "expiresAt is only part of a GTD order";
        }
    }
    else if (0 == c.expiresAtUs)
    {
        return "expiresAt is required with GTD";
    }
    else if (c.expiresAtUs < MIN_API_TIME_US || c.expiresAtUs > MAX_API_TIME_US)
    {
        return "expiresAt must be epoch microseconds between " + std::to_string(MIN_API_TIME_US) + " and " +
            std::to_string(MAX_API_TIME_US);
    }
    return {};
}

std::string fixedText(const char *bytes, std::size_t size)
{
    std::size_t n = 0;
    while (n < size && '\0' != bytes[n])
    {
        ++n;
    }
    return std::string(bytes, n);
}

std::string orderJson(const wire::OrderSnapshotEntry &e)
{
    auto optMoney = [](std::int64_t v) { return 0 == v ? std::string("null") : moneyText(v); };
    std::string out = "{\"orderId\":" + idText(e.orderId);
    out += ",\"clientOrderId\":" + (0 == e.clientOrderIdHigh && 0 == e.clientOrderIdLow
            ? std::string("null") : api::quote(formatUuid(e.clientOrderIdHigh, e.clientOrderIdLow)));
    out += ",\"marketId\":" + idText(e.marketId);
    out += ",\"side\":" + api::quote(nameOf(e.side));
    out += ",\"type\":" + api::quote(nameOf(e.orderType));
    out += ",\"timeInForce\":" + api::quote(nameOf(e.timeInForce));
    out += ",\"price\":" + (priceLess(e.orderType) ? std::string("null") : moneyText(e.price));
    out += ",\"stopPrice\":" + optMoney(e.stopPrice);
    out += ",\"quantity\":" + moneyText(e.quantity);
    out += ",\"filledQuantity\":" + moneyText(e.filledQty);
    out += ",\"remainingQuantity\":" + moneyText(e.remainingQty);
    out += ",\"status\":" + api::quote(nameOf(e.status));
    out += ",\"reason\":null,\"meReason\":null";
    out += ",\"meOrderId\":" + (0 == e.meOrderId ? std::string("null") : idText(e.meOrderId));
    out += ",\"hold\":{\"assetId\":" + idText(e.holdAssetId) + ",\"amount\":" + moneyText(e.holdAmount) + "}";
    out += ",\"createdAt\":" + std::to_string(e.createdAtUs);
    out += ",\"updatedAt\":" + std::to_string(e.updatedAtUs);
    out += ",\"displayQuantity\":" + optMoney(e.displayQty);
    out += ",\"expiresAt\":" + (0 == e.expiresAtUs ? std::string("null") : std::to_string(e.expiresAtUs));
    out += ",\"budget\":" + optMoney(e.budget);
    out += "}";
    return out;
}

std::string orderJson(const wire::OrderEvent &e)
{
    auto optMoney = [](std::int64_t v) { return 0 == v ? std::string("null") : moneyText(v); };
    std::string out = "{\"orderId\":" + idText(e.orderId);
    out += ",\"clientOrderId\":" + (0 == e.clientOrderIdHigh && 0 == e.clientOrderIdLow
            ? std::string("null") : api::quote(formatUuid(e.clientOrderIdHigh, e.clientOrderIdLow)));
    out += ",\"marketId\":" + idText(e.marketId);
    out += ",\"side\":" + api::quote(nameOf(e.side));
    out += ",\"type\":" + api::quote(nameOf(e.orderType));
    out += ",\"timeInForce\":" + api::quote(nameOf(e.timeInForce));
    out += ",\"price\":" + (priceLess(e.orderType) ? std::string("null") : moneyText(e.price));
    out += ",\"stopPrice\":" + optMoney(e.stopPrice);
    out += ",\"quantity\":" + moneyText(e.quantity);
    out += ",\"filledQuantity\":" + moneyText(e.filledQty);
    out += ",\"remainingQuantity\":" + moneyText(e.remainingQty);
    out += ",\"status\":" + api::quote(nameOf(e.status));
    out += ",\"reason\":" + (money::CoreRejectReason::NONE == e.reason ? std::string("null")
            : api::quote(reasonName(e.reason)));
    out += ",\"meReason\":" + (255 == e.meReason ? std::string("null") : std::to_string(e.meReason));
    out += ",\"meOrderId\":" + (0 == e.meOrderId ? std::string("null") : idText(e.meOrderId));
    out += ",\"hold\":{\"assetId\":" + idText(e.holdAssetId) + ",\"amount\":" + moneyText(e.holdAmount) +
        ",\"remaining\":" + moneyText(e.holdRemaining) + "}";
    out += ",\"createdAt\":" + std::to_string(e.createdAtUs);
    out += ",\"updatedAt\":" + std::to_string(e.updatedAtUs);
    out += "}";
    return out;
}

std::string fillJson(const wire::OrderEvent &e)
{
    std::string out = "{\"tradeId\":" + idText(e.tradeId);
    out += ",\"orderId\":" + idText(e.orderId);
    out += ",\"marketId\":" + idText(e.marketId);
    out += ",\"side\":" + api::quote(nameOf(e.side));
    out += ",\"price\":" + moneyText(e.lastPrice);
    out += ",\"quantity\":" + moneyText(e.lastQty);
    out += ",\"maker\":null";
    out += ",\"executedAt\":" + std::to_string(e.updatedAtUs);
    out += "}";
    return out;
}

const char *nameOf(money::EventKind::Value v)
{
    return money::EventKind::c_str(v);
}

bool terminal(money::OrderStatus::Value v)
{
    return money::OrderStatus::FILLED == v || money::OrderStatus::CANCELLED == v || money::OrderStatus::REJECTED == v ||
        money::OrderStatus::EXPIRED == v;
}

namespace {
constexpr const char *UNKNOWN_REASON = "OTHER";
}

const char *reasonName(money::CoreRejectReason::Value reason) noexcept
{
    switch (reason)
    {
        case money::CoreRejectReason::EXCHANGE_HELD: return api::code::EXCHANGE_PAUSED;
        case money::CoreRejectReason::EXCHANGE_SEALED: return api::code::EXCHANGE_CLOSED;
        default: return wire::named(reason) ? money::CoreRejectReason::c_str(reason) : UNKNOWN_REASON;
    }
}

const char *reasonName(money::RejectReason::Value reason) noexcept
{
    switch (reason)
    {
        case money::RejectReason::EXCHANGE_HELD: return api::code::EXCHANGE_PAUSED;
        case money::RejectReason::EXCHANGE_SEALED: return api::code::EXCHANGE_CLOSED;
        default: return wire::named(reason) ? money::RejectReason::c_str(reason) : UNKNOWN_REASON;
    }
}

std::string gateReasonsJson(std::uint32_t bits)
{
    std::string out = "[";
    bool first = true;
    const std::uint32_t unknown = wire::unnamedGateReasons(bits);
    bits &= ~unknown;
    for (unsigned b = 0; b < 32; ++b)
    {
        if (0 == (bits & (1u << b)))
        {
            continue;
        }
        const auto value = static_cast<money::GateReason::Value>(b);
        const char *name = money::GateReason::EXCHANGE_HELD == value ? api::code::EXCHANGE_PAUSED
            : money::GateReason::EXCHANGE_SEALED == value ? api::code::EXCHANGE_CLOSED : money::GateReason::c_str(value);
        out += (first ? "" : ",") + api::quote(name);
        first = false;
    }
    if (0 != unknown)
    {
        out += (first ? "" : ",") + api::quote(UNKNOWN_REASON);
    }
    return out + "]";
}

std::string haltedByJson(money::HaltedBy::Value haltedBy)
{
    return api::quote(money::HaltedBy::c_str(haltedBy));
}

const char *unavailableText(const Mapping &m) noexcept
{
    const std::string_view code = m.code;
    if (m.unknown)
    {
        return "the exchange did not take the request and gave a reason this gateway does not know; send the same "
            "request again later";
    }
    if (api::code::EXCHANGE_PAUSED == code)
    {
        return "the exchange is paused; nothing was recorded, send the same request again when it is open";
    }
    if (api::code::EXCHANGE_CLOSED == code)
    {
        return "this exchange has closed for good; nothing was recorded, do not send the request here again";
    }
    if (api::code::START_CHECK == code)
    {
        return "the exchange is checking itself after a restart; new orders and withdrawals wait. Nothing was recorded, "
            "send the same request again";
    }
    if (api::code::CORE_BEHIND == code)
    {
        return "the exchange is closed: its core is behind and an operator has to act; nothing was recorded";
    }
    if (api::code::MATCH_BEHIND == code)
    {
        return "the exchange is closed: its matching engine is behind; nothing was recorded";
    }
    if (api::code::EXCHANGE_FULL == code)
    {
        // Retry-After only where waiting helps
        return m.retryAfterMs >= 0
            ? "the exchange is full for a moment; nothing was recorded, room comes back by itself, send the same request again"
            : "the exchange is full and waiting alone makes no room; nothing was recorded, the same request with the same "
              "key can be sent again later";
    }
    if (api::code::NO_MATCHING == code)
    {
        return "the exchange takes no new orders and no amends: matching is not available; nothing was placed or changed, "
            "try again shortly";
    }
    return "order entry is closed";
}

bool namesOrder(std::uint16_t templateId) noexcept
{
    return wire::tid::CANCEL_ORDER == templateId || wire::tid::AMEND_ORDER == templateId;
}

money::CoreRejectReason::Value clientReason(money::CoreRejectReason::Value reason, std::uint16_t refTemplateId) noexcept
{
    return money::CoreRejectReason::NOT_OWNER == reason && namesOrder(refTemplateId)
        ? money::CoreRejectReason::UNKNOWN_ORDER : reason;
}

Mapping mapOrderReject(money::CoreRejectReason::Value reason, std::uint16_t refTemplateId)
{
    using R = money::CoreRejectReason;
    Mapping m;
    auto set = [&m](unsigned status, const char *code, bool keyFinal, std::int64_t retryAfterMs = -1) {
        m.status = status;
        m.code = code;
        m.keyFinal = keyFinal;
        m.retryAfterMs = retryAfterMs;
    };
    switch (reason)
    {
        case R::MISSING_REQUEST_ID:
        case R::UNSUPPORTED_FLAGS:
        case R::UNSUPPORTED_TIF:
            set(400, api::code::VALIDATION, false);
            break;
        case R::UNAUTHORIZED_CLASS:
            set(403, api::code::FORBIDDEN, false);
            m.critical = true;
            break;
        case R::NOT_OWNER:
            m.critical = !namesOrder(refTemplateId);
            set(m.critical ? 403 : 404, m.critical ? api::code::FORBIDDEN : api::code::NOT_FOUND, false);
            break;
        case R::UNKNOWN_ORDER:
        case R::UNKNOWN_MARKET:
            set(404, api::code::NOT_FOUND, false);
            break;
        case R::REQUEST_ID_PAYLOAD_MISMATCH:
        case R::DUPLICATE_CLIENT_ORDER_ID:
        case R::NOT_OPEN:
        case R::AMEND_PENDING:
        case R::EXPIRED:
            set(409, api::code::CONFLICT, false);
            break;
        case R::PRICE_OUT_OF_BAND:
        case R::PRICE_OFF_TICK:
        case R::QTY_OFF_LOT:
            set(422, api::code::REJECTED, false);
            break;
        case R::INSUFFICIENT_FUNDS:
        case R::SIZE_TOO_SMALL:
        case R::SIZE_TOO_LARGE:
        case R::NOTIONAL_TOO_SMALL:
        case R::NOTIONAL_TOO_LARGE:
        case R::PRICE_COLLAR:
        case R::OPEN_ORDER_LIMIT:
        case R::POSITION_LIMIT:
        case R::NO_REFERENCE_PRICE:
        case R::STOP_WOULD_TRIGGER_IMMEDIATELY:
            set(422, api::code::REJECTED, true);
            break;
        case R::INVALID:
            if (wire::tid::CREATE_ORDER == refTemplateId || wire::tid::AMEND_ORDER == refTemplateId)
            {
                // The late INVALID: stored under the key. This holds only while createShapeProblem refuses, at the
                // gateway, every shape the core answers INVALID without storing it (OrderEngine.syntheticFieldsValid
                // and the early checks of applyCreate, for example expiresAt without GTD). A core change to those
                // checks must be mirrored there, or this keyFinal is wrong for the new case.
                set(422, api::code::REJECTED, true);
            }
            else
            {
                m.defect = true;
            }
            break;
        case R::RATE_LIMIT:
            set(429, api::code::RATE_LIMITED, true, 1000);
            break;
        // a bound of the whole exchange is reached, not one of this user; nothing was recorded
        case R::TOO_MANY_PENDING_REQUESTS: // room comes back as remembered requests end
            set(503, api::code::EXCHANGE_FULL, false, 1000);
            break;
        case R::TOO_MANY_OPEN_ORDERS: // room comes only when an order ends or the operator raises the bound
            set(503, api::code::EXCHANGE_FULL, false);
            break;
        case R::GATE_CLOSED:
            set(503, api::code::ADMISSION_CLOSED, false, 1000);
            break;
        case R::CIRCUIT_BREAKER:
            set(503, api::code::ADMISSION_CLOSED, true, 1000);
            break;
        // the core recorded nothing for these four: neither the request id nor the client order id is taken
        case R::START_CHECK:
            set(503, api::code::START_CHECK, false, START_CHECK_RETRY_MS);
            m.retryHint = true;
            break;
        case R::CORE_BEHIND:
            set(503, api::code::CORE_BEHIND, false); // no Retry-After: it does not end by itself
            break;
        case R::MATCH_BEHIND:
            set(503, api::code::MATCH_BEHIND, false);
            break;
        case R::NO_MATCHING:
            set(503, api::code::NO_MATCHING, false, 1000); // ends by itself once the core reaches matching again
            break;
        // the core recorded nothing for these two either, for a cancel as for a create or an amend; no Retry-After:
        // nobody can say when a pause ends, and a closed exchange never opens again
        case R::EXCHANGE_HELD:
            set(503, api::code::EXCHANGE_PAUSED, false);
            break;
        case R::EXCHANGE_SEALED:
            set(503, api::code::EXCHANGE_CLOSED, false);
            break;
        // a person blocked the account's new orders, and nothing was recorded; a cancel never gets this answer
        case R::ACCOUNT_LOCKED:
            set(403, api::code::ACCOUNT_LOCKED, false);
            m.text = "new orders and amends are blocked for this account; nothing was recorded, open orders can still be "
                "cancelled";
            break;
        default:
            if (!wire::named(reason))
            {
                // Refused by a newer core. Whether the core remembers the refusal is not known: keyFinal false makes
                // the client repeat under the same key, which can never be taken twice.
                set(503, api::code::ADMISSION_CLOSED, false);
                m.unknown = true;
                break;
            }
            // HOLD_MISMATCH, SEAL_NOT_READY, MONEY_MOVED, LIMITS_MISSING, LIMIT_BELOW_USE, LIMIT_ABOVE_MATCH,
            // UNKNOWN_USER, NOT_CANCELS_ONLY, FEED_HALTED and ME_LANE_INACTIVE (answers to ADMIN only),
            // CANCELLED_BY_ADMIN (an order event only), HOLD_FAULT, the ME_* family (an ME decision is never
            // synchronous), UNREGISTERED_SESSION and NOT_RESUMABLE (the session answers those itself), NONE
            m.defect = true;
            break;
    }
#ifdef GW_NC_KEYFINAL_INVERTED
    // test-only control: keyFinal inverted for every reason
    m.keyFinal = !m.keyFinal;
#endif
    return m;
}

Mapping mapMoneyReject(money::RejectReason::Value reason)
{
    using R = money::RejectReason;
    Mapping m;
    switch (reason)
    {
        case R::INSUFFICIENT_FUNDS:
        case R::INVALID_AMOUNT:
        case R::BALANCE_OVERFLOW:
            m.status = 422;
            m.code = api::code::REJECTED;
            break;
        case R::REQUEST_ID_MISMATCH:
            m.status = 409;
            m.code = api::code::CONFLICT;
            break;
        case R::START_CHECK: // a deposit or a withdrawal: nothing was recorded for its request id
            m.status = 503;
            m.code = api::code::START_CHECK;
            m.retryAfterMs = START_CHECK_RETRY_MS;
            m.retryHint = true;
            break;
        case R::CORE_BEHIND:
            m.status = 503;
            m.code = api::code::CORE_BEHIND;
            break;
        case R::EXCHANGE_HELD: // a deposit or a withdrawal: nothing was recorded for its request id
            m.status = 503;
            m.code = api::code::EXCHANGE_PAUSED;
            break;
        case R::EXCHANGE_SEALED:
            m.status = 503;
            m.code = api::code::EXCHANGE_CLOSED;
            break;
        case R::TOO_MANY_PENDING_REQUESTS: // room comes back as remembered requests end
            m.status = 503;
            m.code = api::code::EXCHANGE_FULL;
            m.retryAfterMs = 1000;
            break;
        case R::TOO_MANY_USERS: // the first deposit of a new user: an operator has to raise the bound
            m.status = 503;
            m.code = api::code::EXCHANGE_FULL;
            break;
        case R::ACCOUNT_LOCKED: // a withdrawal: a person blocked the account's withdrawals; nothing was recorded
            m.status = 403;
            m.code = api::code::ACCOUNT_LOCKED;
            m.text = "withdrawals are blocked for this account; nothing was recorded";
            break;
        case R::LIMITS_MISSING: // a deposit before the exchange is set up
            m.status = 503;
            m.code = api::code::ADMISSION_CLOSED;
            break;
        default:
            if (!wire::named(reason)) // as in mapOrderReject
            {
                m.status = 503;
                m.code = api::code::ADMISSION_CLOSED;
                m.unknown = true;
                break;
            }
            m.defect = true; // UNKNOWN_HOLD cannot reach a gateway; NONE is never a reject
            break;
    }
#ifdef GW_NC_KEYFINAL_INVERTED
    m.keyFinal = !m.keyFinal;
#endif
    return m;
}

}}}
