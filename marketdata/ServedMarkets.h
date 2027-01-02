#ifndef GATEWAY_MARKETDATA_SERVED_MARKETS_H
#define GATEWAY_MARKETDATA_SERVED_MARKETS_H

#include <array>
#include <atomic>
#include <cstdint>
#include <vector>

#include "gateway/common/Status.h"

// ServedMarkets - the market ids oe-marketdata serves, one set for the whole process. It starts as MD_EXPECTED_MARKETS
// (a minimum) and only grows: an id 1..500 joins when something of it arrives from the ME (a book frame, a journal
// trade) or when the market history already holds it (a market added before the last restart). An id nothing arrived
// for is not served: it is not on /health and no readiness condition looks at it. A client may still ask for it
// (BookCore.h, CandleRoute.h: an empty book marked stale, no candles); asking never adds it. Any thread may read and
// add; an addition allocates nothing.

namespace openexchange { namespace gateway { namespace marketdata {

inline constexpr int MARKET_ID_MAX_SERVED = static_cast<int>(MD_MARKET_SLOTS);

class ServedMarkets
{
public:
    explicit ServedMarkets(const std::vector<int> &expected)
    {
        for (const int id : expected)
        {
            add(id);
        }
    }

    static constexpr bool valid(std::int64_t marketId) noexcept
    {
        return marketId >= 1 && marketId <= MARKET_ID_MAX_SERVED;
    }

    // True when `marketId` joined now; false when it was served already or is outside 1..500 (never served).
    bool add(std::int64_t marketId) noexcept
    {
        if (!valid(marketId) || has(marketId))
        {
            return false;
        }
        return 0 == (word(marketId).fetch_or(bit(marketId), std::memory_order_acq_rel) & bit(marketId));
    }

    bool has(std::int64_t marketId) const noexcept
    {
        return valid(marketId) && 0 != (word(marketId).load(std::memory_order_acquire) & bit(marketId));
    }

    std::vector<int> ids() const // ascending
    {
        std::vector<int> out;
        for (int id = 1; id <= MARKET_ID_MAX_SERVED; ++id)
        {
            if (has(id))
            {
                out.push_back(id);
            }
        }
        return out;
    }

private:
    // one bit per supported market id, 64 to a word
    using Word = std::atomic<std::uint64_t>;
    static constexpr std::uint64_t bit(std::int64_t marketId) noexcept
    {
        return std::uint64_t{ 1 } << ((marketId - 1) % 64);
    }
    Word &word(std::int64_t marketId) noexcept { return m_ids[static_cast<std::size_t>((marketId - 1) / 64)]; }
    const Word &word(std::int64_t marketId) const noexcept { return m_ids[static_cast<std::size_t>((marketId - 1) / 64)]; }

    std::array<Word, (MD_MARKET_SLOTS + 63) / 64> m_ids{};
};

}}}

#endif
