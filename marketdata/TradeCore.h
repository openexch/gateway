#ifndef GATEWAY_MARKETDATA_TRADE_CORE_H
#define GATEWAY_MARKETDATA_TRADE_CORE_H

#include <cstddef>
#include <cstdint>
#include <deque>
#include <functional>
#include <map>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "BookCore.h"
#include "Candles.h"
#include "TradePath.h"

// TradeCore - the live trade side of oe-marketdata, owned by the duty thread: the recent tape, the 1m candles and the
// tickers in memory, and the frames made of them. Pure: no socket, no PostgreSQL, the clocks are injected.
//
// It starts once, from the relations (onTradePathStart: the writer read them at the commit cursor the trade path
// starts from), and then moves only by the live trades the journal follower hands on (each once, in journal order, never
// under a halt; TradePath.h). Before the start it holds nothing: the tape, the candles and the ticker do not exist, and
// BookCore sends HISTORY_UNAVAILABLE instead of an empty series.
//
// Live trades are buffered and applied at the flush: at once when none ran in the last MD_TRADE_FLUSH_MS, else
// MD_TRADE_FLUSH_MS after the last one (a burst makes at most one flush per that time). So the memory
// state is always "as of the last flush": an initial state built from it never holds a trade a later flush sends
// again, and a subscriber sees each trade once (in its initial tape or in a flush after it). Per market with trades,
// in market id order, a flush makes: TRADES_BATCH (the market's trades in journal order), its TICKER_STATS, then one
// CANDLE_UPDATE per 1m bucket the batch touched, oldest first, with the bucket's whole value.
//
// The ticker is tickerOf (Candles.h) over the memory 1m candles, as of max(the wall clock, the newest trade's journal
// clusterTimeUs), in epoch microseconds (the wall clock is read in microseconds too): a trade stamped ahead of this host's clock still counts. A market with trades and none in the window keeps
// its newest trade's price with every 24 h value 0 and stays in TICKERS; a market that never traded is absent. The
// TICKERS of an initial state names every market with a ticker. Every MD_TICKERS_INTERVAL_MS one goes to every
// connection with the entries that changed since the last one, and none when nothing did (the entries are compared, not
// the frame's timestamp). The memory keeps the newest MD_RECENT_TRADES trades per market, and the newest MD_CANDLE_HISTORY 1m buckets plus every bucket the 24 h window
// can still reach.

namespace openexchange { namespace gateway { namespace marketdata {

struct TradeCoreSettings
{
    std::vector<int> expectedMarkets;
    std::size_t recentTrades = 50;
    std::size_t candleHistory = 200;
    std::int64_t flushMs = 20;
    std::int64_t tickersIntervalMs = 1000;
};

class TradeCore final : public LiveTrades
{
public:
    TradeCore(TradeCoreSettings settings, std::function<std::int64_t()> wallClockUs);

    // ---- the journal follower (LiveTrades)
    void onTradePathStart(MarketSeed seed) override;
    void onLiveTrade(const TradeRow &trade) override;

    // ---- BookCore (the duty thread)
    bool started() const noexcept { return m_started; }
    // The market history held a trade at the start, or one was read since: some book has been touched in its genesis.
    bool anyTrade() const noexcept { return m_anyTrade; }
    // True once, the first time it is asked after the start: every connection gets a fresh initial state.
    bool takeStart() noexcept;
    // The frames of a flush that is due, per market (in market id order, each market's frames in sending order).
    std::vector<std::pair<int, Frame>> flushDue(std::int64_t nowNs);
    // The TICKERS frame of the markets whose entry changed, when the interval passed and there is one.
    std::optional<Frame> tickersDue(std::int64_t nowNs);

    // the initial state's parts (after the start)
    Frame tickerStats(int marketId) const;
    Frame tickers() const;
    Frame tape(int marketId) const;
    Frame candleHistory(int marketId) const;

    std::size_t buffered() const noexcept { return m_buffer.size(); }

private:
    struct Market
    {
        std::deque<TradeRow> tape;
        std::deque<CandleRow> candles; // 1m, ascending by bucket
        std::int64_t lastTradeUs = 0;
        // The ticker as it was last computed. It moves only when the candles do (fresh = false) or when asOf enters
        // another minute: the 24 h window then reaches other buckets. Every market is asked each tickers interval.
        struct Computed
        {
            bool fresh = false;
            std::int64_t from = 0, to = 0; // the minutes at or after the window's start and at or before asOf
            std::optional<Ticker> ticker;
            std::string entry;             // its entry of TICKERS, empty without a ticker
        };
        mutable Computed computed;
        std::string sentEntry; // as the connections have it: from the last TICKERS that named the market
    };

    std::int64_t asOf() const;
    const Market::Computed &computedOf(int marketId, const Market &m, std::int64_t asOfUs) const;
    std::optional<Ticker> tickerOf(int marketId, std::int64_t asOfUs) const;
    std::string tickerEntries(std::int64_t asOfUs) const;
    void prune(Market &m, std::int64_t asOfUs);
    Market *market(int marketId);
    const Market *market(int marketId) const;

    TradeCoreSettings m_settings;
    std::function<std::int64_t()> m_wallClockUs;
    std::map<int, Market> m_markets;
    bool m_started = false;
    bool m_anyTrade = false;
    bool m_startTaken = false;
    std::vector<TradeRow> m_buffer;
    std::int64_t m_nextFlushNs = 0;         // no flush before it (monotonic)
    std::int64_t m_maxTradeUs = 0;
    std::int64_t m_nextTickersNs = -1;
};

}}}

#endif
