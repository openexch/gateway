#include "TradeCore.h"

#include <algorithm>
#include <memory>

namespace openexchange { namespace gateway { namespace marketdata {

namespace {

constexpr std::int64_t MINUTE_US = 60 * MICROS_PER_SECOND;

Frame make(std::string text, FrameType type)
{
    return Frame{ std::make_shared<const std::string>(std::move(text)), type };
}

}

TradeCore::TradeCore(TradeCoreSettings settings, std::function<std::int64_t()> wallClockUs) :
    m_settings(std::move(settings)), m_wallClockUs(std::move(wallClockUs))
{
}

TradeCore::Market *TradeCore::market(int marketId)
{
    const auto it = m_markets.find(marketId);
    return m_markets.end() == it ? nullptr : &it->second;
}

const TradeCore::Market *TradeCore::market(int marketId) const
{
    const auto it = m_markets.find(marketId);
    return m_markets.end() == it ? nullptr : &it->second;
}

void TradeCore::onTradePathStart(MarketSeed seed)
{
    m_markets.clear();
    m_buffer.clear();
    m_maxTradeUs = 0;
    for (const int id : m_settings.expectedMarkets)
    {
        m_markets[id] = Market{};
    }
    for (MarketSeed::Market &s : seed.markets)
    {
        m_anyTrade = m_anyTrade || !s.tape.empty() || !s.candles1m.empty();
        Market *m = &m_markets[s.marketId]; // an expected market, or another one the market history holds
        for (const TradeRow &t : s.tape)
        {
            m->tape.push_back(t);
            m->lastTradeUs = std::max(m->lastTradeUs, t.executedAtUs);
        }
        while (m->tape.size() > m_settings.recentTrades)
        {
            m->tape.pop_front();
        }
        std::sort(s.candles1m.begin(), s.candles1m.end(),
            [](const CandleRow &a, const CandleRow &b) { return a.bucketStartUs < b.bucketStartUs; });
        for (const CandleRow &c : s.candles1m)
        {
            m->candles.push_back(c);
            // a bucket starts at or before its trades: the newest bucket bounds the newest trade from below
            m->lastTradeUs = std::max(m->lastTradeUs, c.bucketStartUs);
        }
        m_maxTradeUs = std::max(m_maxTradeUs, m->lastTradeUs);
    }
    const std::int64_t at = asOf();
    for (auto &kv : m_markets)
    {
        prune(kv.second, at);
    }
    m_lastTickers = tickerEntries(at);
    m_nextTickersNs = -1;
    m_started = true;
    m_startTaken = false;
}

void TradeCore::onLiveTrade(const TradeRow &trade)
{
    if (!m_started)
    {
        return; // never before the start; a market id outside 1..64 never reaches here (UNKNOWN_MARKET halts first)
    }
    m_buffer.push_back(trade);
    m_anyTrade = true;
}

bool TradeCore::takeStart() noexcept
{
    if (!m_started || m_startTaken)
    {
        return false;
    }
    m_startTaken = true;
    return true;
}

std::int64_t TradeCore::asOf() const
{
    return std::max(m_wallClockUs(), m_maxTradeUs);
}

std::optional<Ticker> TradeCore::tickerOf(int marketId, std::int64_t asOfUs) const
{
    const Market *m = market(marketId);
    if (nullptr == m)
    {
        return std::nullopt;
    }
    if (!m->candles.empty())
    {
        const std::vector<CandleRow> candles(m->candles.begin(), m->candles.end());
        if (std::optional<Ticker> t = marketdata::tickerOf(marketId, candles, asOfUs))
        {
            return t;
        }
    }
    // a quiet market (trades, none in the 24 h window): the newest trade's price, every 24 h value 0, and it stays in
    // TICKERS (the old service's rule); a market that never traded has no price and no entry
    Ticker quiet;
    quiet.marketId = marketId;
    if (!m->tape.empty())
    {
        quiet.lastPrice = m->tape.back().price; // the tape is in journal order: the newest trade last
    }
    else if (!m->candles.empty())
    {
        quiet.lastPrice = m->candles.back().close;
    }
    else
    {
        return std::nullopt;
    }
    return quiet;
}

std::string TradeCore::tickerEntries(std::int64_t asOfUs) const
{
    std::vector<std::pair<Ticker, std::int64_t>> list;
    for (const auto &kv : m_markets)
    {
        if (const std::optional<Ticker> t = tickerOf(kv.first, asOfUs))
        {
            list.emplace_back(*t, kv.second.lastTradeUs);
        }
    }
    return renderTickerEntries(list);
}

void TradeCore::prune(Market &m, std::int64_t asOfUs)
{
    const std::int64_t reach = asOfUs - TICKER_WINDOW_US - MINUTE_US;
    while (m.candles.size() > m_settings.candleHistory && m.candles.front().bucketStartUs < reach)
    {
        m.candles.pop_front();
    }
}

std::vector<std::pair<int, Frame>> TradeCore::flushDue(std::int64_t nowNs)
{
    std::vector<std::pair<int, Frame>> out;
#ifdef MD_NC_FLUSH_WINDOW_FIRST
    if (!m_buffer.empty() && m_nextFlushNs < nowNs - m_settings.flushMs * 1'000'000LL)
    {
        m_nextFlushNs = nowNs + m_settings.flushMs * 1'000'000LL; // the first trade waits a window too
    }
#endif
    if (m_buffer.empty() || nowNs < m_nextFlushNs)
    {
        return out;
    }
    m_nextFlushNs = nowNs + m_settings.flushMs * 1'000'000LL;
    const std::int64_t wallUs = m_wallClockUs(); // the envelope's sending time (epoch microseconds)
    std::map<int, std::vector<TradeRow>> byMarket;
    for (const TradeRow &t : m_buffer)
    {
        byMarket[t.marketId].push_back(t);
        m_maxTradeUs = std::max(m_maxTradeUs, t.executedAtUs);
    }
    m_buffer.clear();
    const std::int64_t at = std::max(wallUs, m_maxTradeUs);
    for (auto &kv : byMarket)
    {
        const int id = kv.first;
        Market &m = m_markets[id]; // the first trades of a market the ME added make it here
        const std::vector<TradeRow> &trades = kv.second;
        for (const TradeRow &t : trades)
        {
            m.tape.push_back(t);
            m.lastTradeUs = std::max(m.lastTradeUs, t.executedAtUs);
        }
        while (m.tape.size() > m_settings.recentTrades)
        {
            m.tape.pop_front();
        }
        // the batch's 1m aggregates merged into the memory buckets by the rule the store uses
        std::vector<std::int64_t> touched;
        for (const auto &ckv : aggregate(trades, wallUs))
        {
            const CandleRow &c = ckv.second;
            if (60 != c.intervalS)
            {
                continue;
            }
            const auto pos = std::lower_bound(m.candles.begin(), m.candles.end(), c.bucketStartUs,
                [](const CandleRow &a, std::int64_t b) { return a.bucketStartUs < b; });
            if (m.candles.end() != pos && pos->bucketStartUs == c.bucketStartUs)
            {
                mergeCandle(*pos, c);
            }
            else
            {
                m.candles.insert(pos, c);
            }
            touched.push_back(c.bucketStartUs);
        }
        out.emplace_back(id, make(renderTradesBatch(id, trades, wallUs), FrameType::TRADES_BATCH));
        out.emplace_back(id, make(renderTickerStats(id, tickerOf(id, at), m.lastTradeUs), FrameType::TICKER_STATS));
        std::sort(touched.begin(), touched.end());
        for (const std::int64_t bucket : touched)
        {
            const auto pos = std::lower_bound(m.candles.begin(), m.candles.end(), bucket,
                [](const CandleRow &a, std::int64_t b) { return a.bucketStartUs < b; });
            out.emplace_back(id, make(renderCandleUpdate(id, *pos), FrameType::CANDLE_UPDATE));
        }
        prune(m, at);
    }
    return out;
}

std::optional<Frame> TradeCore::tickersDue(std::int64_t nowNs)
{
    if (!m_started)
    {
        return std::nullopt;
    }
    if (m_nextTickersNs >= 0 && nowNs - m_nextTickersNs < 0)
    {
        return std::nullopt;
    }
    m_nextTickersNs = nowNs + m_settings.tickersIntervalMs * 1'000'000LL;
    const std::int64_t wallUs = m_wallClockUs(); // the envelope's sending time (epoch microseconds)
    const std::int64_t at = std::max(wallUs, m_maxTradeUs);
    for (auto &kv : m_markets)
    {
        prune(kv.second, at);
    }
    std::string entries = tickerEntries(at);
    if (entries == m_lastTickers)
    {
        return std::nullopt;
    }
    m_lastTickers = std::move(entries);
    return make(renderTickers(m_lastTickers, wallUs), FrameType::TICKERS);
}

Frame TradeCore::tickerStats(int marketId) const
{
    const Market *m = market(marketId);
    return make(renderTickerStats(marketId, tickerOf(marketId, asOf()), nullptr == m ? 0 : m->lastTradeUs),
        FrameType::TICKER_STATS);
}

Frame TradeCore::tickers() const
{
    return make(renderTickers(tickerEntries(asOf()), m_wallClockUs()), FrameType::TICKERS);
}

Frame TradeCore::tape(int marketId) const
{
    const Market *m = market(marketId);
    std::vector<TradeRow> trades;
    if (nullptr != m)
    {
        trades.assign(m->tape.begin(), m->tape.end());
    }
    return make(renderTradesBatch(marketId, trades, m_wallClockUs()), FrameType::TRADES_BATCH);
}

Frame TradeCore::candleHistory(int marketId) const
{
    const Market *m = market(marketId);
    std::vector<CandleRow> candles;
    if (nullptr != m)
    {
        const std::size_t n = std::min(m->candles.size(), m_settings.candleHistory);
        candles.assign(m->candles.end() - static_cast<std::ptrdiff_t>(n), m->candles.end());
    }
    return make(renderCandleHistory(marketId, "1m", candles), FrameType::CANDLE_HISTORY);
}

}}}
