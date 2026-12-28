#ifndef GATEWAY_MARKETDATA_SERVED_MARKETS_H
#define GATEWAY_MARKETDATA_SERVED_MARKETS_H

#include <atomic>
#include <cstdint>
#include <vector>

#include "gateway/common/Status.h"

// ServedMarkets - the market ids oe-marketdata serves, one set for the whole process. It starts as MD_EXPECTED_MARKETS
// (a minimum) and only grows: an id 1..64 joins when something of it arrives from the ME (a book frame, a journal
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

    // True when `marketId` joined now; false when it was served already or is outside 1..64 (never served).
    bool add(std::int64_t marketId) noexcept
    {
        if (!valid(marketId) || has(marketId))
        {
            return false;
        }
        return 0 == (m_ids.fetch_or(bit(marketId), std::memory_order_acq_rel) & bit(marketId));
    }

    bool has(std::int64_t marketId) const noexcept
    {
        return valid(marketId) && 0 != (m_ids.load(std::memory_order_acquire) & bit(marketId));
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
    static_assert(64 == MD_MARKET_SLOTS, "one bit per supported market id");
    static constexpr std::uint64_t bit(std::int64_t marketId) noexcept { return std::uint64_t{ 1 } << (marketId - 1); }

    std::atomic<std::uint64_t> m_ids{ 0 };
};

}}}

#endif
