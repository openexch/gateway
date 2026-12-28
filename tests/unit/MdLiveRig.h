#ifndef GATEWAY_TESTS_MD_LIVE_RIG_H
#define GATEWAY_TESTS_MD_LIVE_RIG_H

// The live trade side of oe-marketdata as the duty thread drives it (BookCore with a TradeCore attached), with fixed
// clocks and a fixed market history, for the T0 cases (MarketDataLiveTest.cpp) and the frame samples the shape rows
// read (MarketDataTest.cpp).

#include <cstdint>
#include <cstring>
#include <deque>
#include <memory>
#include <set>
#include <string>
#include <utility>
#include <vector>

#include "gateway/common/Readiness.h"

#include "BookCore.h"
#include "MarketDataFeed.h"
#include "TradeCore.h"

namespace mdlive {

using namespace openexchange::gateway;
using namespace openexchange::gateway::marketdata;

constexpr std::int64_t MS = 1'000'000LL;
constexpr std::int64_t E8 = 100'000'000LL;
constexpr std::int64_t T0 = 1'700'000'040'000LL; // a minute boundary (ms)

struct Seen
{
    std::string text;
    FrameType type;
};

class Client final : public Outlet
{
public:
    bool offer(const Frame &f) override
    {
        frames.push_back({ *f.text, f.type });
        return true;
    }
    void resyncBegins() override {}
    std::vector<Seen> frames;
};

// `ts` in epoch milliseconds (to keep the cases readable); the trade carries it in microseconds plus 999 us, which the
// frames keep (every frame time is epoch microseconds, the ME journal's clusterTimeUs as is).
inline TradeRow trade(std::int64_t id, std::int32_t market, std::int64_t price, std::int64_t qty, bool buy,
    std::int64_t ts)
{
    TradeRow t;
    t.marketId = market;
    t.tradeId = id;
    t.price = price;
    t.quantity = qty;
    t.takerIsBuy = buy;
    t.executedAtUs = ts * 1000 + 999;
    t.journalSeq = id * 2;
    return t;
}

// The market history the rig starts from: market 3 with trades 101..104 over two minutes, market 1 with one trade a
// day and a half old (no price in the 24 h window), market 2 empty.
inline std::vector<TradeRow> seedTrades()
{
    return { trade(101, 3, 1'500'000'000'000, 50'000'000, true, T0 + 1'000),
        trade(102, 3, 1'500'100'000'000, 25'000'000, false, T0 + 30'000),
        trade(103, 3, 1'499'900'000'000, 10'000'000, true, T0 + 61'000),
        trade(104, 3, 1'500'050'000'000, 40'000'000, false, T0 + 90'000),
        trade(51, 1, 20 * E8, 3 * E8, true, T0 - 36 * 3'600'000LL) };
}

inline MarketSeed seedOf(const std::vector<TradeRow> &trades, std::size_t recent)
{
    MarketSeed seed;
    std::set<int> ids = { 1, 2, 3 };
    for (const TradeRow &t : trades)
    {
        ids.insert(t.marketId); // the writer reads every market the relations hold
    }
    for (const int id : ids)
    {
        MarketSeed::Market m;
        m.marketId = id;
        std::vector<TradeRow> mine;
        for (const TradeRow &t : trades)
        {
            if (t.marketId == id)
            {
                mine.push_back(t);
            }
        }
        for (const auto &kv : aggregate(mine))
        {
            if (60 == kv.second.intervalS)
            {
                m.candles1m.push_back(kv.second);
            }
        }
        const std::size_t from = mine.size() > recent ? mine.size() - recent : 0;
        m.tape.assign(mine.begin() + static_cast<std::ptrdiff_t>(from), mine.end());
        seed.markets.push_back(std::move(m));
    }
    return seed;
}

// The meEpoch the ME's golden heartbeat carries: the epoch every rig's market data has unless a case says otherwise.
std::int64_t heartbeatEpoch();
// The golden heartbeat with another epoch.
std::vector<std::uint8_t> heartbeatOf(std::int64_t epoch);

// What the library's reader asks of a cluster client: one session, and the stream's frames in order.
struct ClientStub
{
    explicit ClientStub(const std::int64_t &clock) : now(clock) {}
    bool hasSession() const noexcept { return open; }
    std::uint64_t sessionEpoch() const noexcept { return sessions; }
    std::int64_t leadershipTermId() const noexcept { return term; }
    std::int64_t nanoTime() const noexcept { return now; }
    bool isMarketDataConnected() const noexcept { return open && subscribed; }
    bool isMarketDataSubscribed() const noexcept { return open && subscribed; }
    std::uint64_t marketDataSubscriptions() const noexcept { return subscriptions; }
    void renewMarketData() // what the closed subscription had not handed over is lost
    {
        stream.clear();
        subscriptions++;
    }
    template<typename Handler>
    int pollMarketData(Handler &&handler, int limit)
    {
        int n = 0;
        while (subscribed && n < limit && !stream.empty())
        {
            const std::vector<std::uint8_t> frame = std::move(stream.front());
            stream.pop_front();
            n++;
            handler(cluster_tools::client::EgressFragment{ frame.data(), frame.size(), 1 });
        }
        return n;
    }

    const std::int64_t &now;
    bool open = true;
    bool subscribed = true; // false: the session is open, its market data subscription is refused
    std::uint64_t sessions = 1;
    std::uint64_t subscriptions = 1;
    std::int64_t term = 1;
    std::deque<std::vector<std::uint8_t>> stream;
};

// The ME as the duty thread meets it: a session (open in term 1 from the start) and its market data stream, through
// the feed the binary uses.
struct Me
{
    Me(BookCore &c, MdStats &s, const std::int64_t &clock) : core(c), stats(s), client(clock), feed(client, c, s, 15'000) {}
    void up(std::int64_t term)
    {
        client.open = true;
        client.sessions++;
        client.term = term;
        client.renewMarketData(); // a session has a subscription of its own
        core.onSessionUp(client.now);
        feed.poll(64, client.now);
    }
    void leader(std::int64_t term) // the session learns of a new leader
    {
        client.term = term;
        feed.poll(64, client.now);
        core.onSessionLeader(client.now);
    }
    void down()
    {
        client.open = false;
        core.onSessionEnd(client.now);
    }
    void egress(const std::vector<std::uint8_t> &frame, std::int64_t frameTerm)
    {
        feed.onEgress(frame.data(), frame.size(), frameTerm, client.now);
        feed.poll(64, client.now);
    }
    // one market data frame, sent by the leader of `term` in `epoch`
    void data(std::vector<std::uint8_t> frame, std::int64_t term, std::int64_t epoch)
    {
        std::memcpy(frame.data() + 8, &term, sizeof term);
        std::memcpy(frame.data() + 16, &epoch, sizeof epoch);
#ifdef MD_NC_NO_STREAM_RULES
        core.onMarketData(frame.data(), frame.size(), client.now); // control build only: past the library's reader
#else
        client.stream.push_back(std::move(frame));
        feed.poll(64, client.now);
#endif
    }
    // one market data frame as it is, with nothing stamped into it, for the frames that have no room for it
    void raw(std::vector<std::uint8_t> frame)
    {
        client.stream.push_back(std::move(frame));
        feed.poll(64, client.now);
    }
    bool lost() { return feed.takeBehind(client.now); } // the feed gives the session up
    // the feed takes a new subscription; `traded`: the history holds a trade of this genesis
    bool renewed(bool traded)
    {
        return feed.renewSilent(client.now, [traded] { return traded; });
    }

    BookCore &core;
    MdStats &stats;
    ClientStub client;
    MarketDataFeed<ClientStub> feed;
};

struct LiveRig
{
    explicit LiveRig(std::vector<int> expected = { 1, 2, 3 }, std::size_t recent = 3, std::size_t history = 4) :
        served(expected), core(BookCoreSettings{ expected, MarketDataReadyBounds{ 10'000, 15'000 } }, served, stats, [this] { return wallUs; }),
        trades(TradeCoreSettings{ expected, recent, history, 20, 1000 }, [this] { return wallUs; }, [this] { return now; }),
        recentTrades(recent), me(core, stats, now)
    {
        core.attachTrades(&trades);
    }
    std::shared_ptr<Client> open(std::uint64_t id)
    {
        auto c = std::make_shared<Client>();
        core.open(id, c);
        return c;
    }
    void egress(const std::vector<std::uint8_t> &frame)
    {
        me.egress(frame, 1);
    }
    void data(const std::vector<std::uint8_t> &frame) { me.data(frame, 1, heartbeatEpoch()); }
    // the trade path starts from the market history (the writer read it) and the duty cycle runs
    void start(const std::vector<TradeRow> &history)
    {
        trades.onTradePathStart(seedOf(history, recentTrades));
        core.doWork(now);
    }
    void live(const TradeRow &t) { trades.onLiveTrade(t); }
    // one duty cycle `ms` later
    void cycle(std::int64_t ms)
    {
        now += ms * MS;
        wallUs += ms * 1000;
        core.doWork(now);
    }

    std::int64_t wallUs = (T0 + 150'000) * 1000; // the wall clock, epoch microseconds
    std::int64_t now = 5'000 * MS;
    MdStats stats;
    ServedMarkets served; // before core: the core keeps a reference
    BookCore core;
    TradeCore trades;
    std::size_t recentTrades;
    Me me;
};

}

#endif
