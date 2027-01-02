#include "BookCore.h"

#include <algorithm>
#include <cstring>
#include <string_view>

#include "cluster_tools/adapters/sbe/ForwarderCodec.h"
#include "cluster_tools/build_info.h"

#include "TradeCore.h"

namespace openexchange { namespace gateway { namespace marketdata {

namespace fwd = cluster_tools::domain::forwarder;
namespace codec = cluster_tools::sbe_adapter::forwarder_codec;

namespace {

constexpr int MAX_MARKET_ID = MARKET_ID_MAX_SERVED;
static_assert(std::string_view(MARKET_DATA_ORDER_SCHEMA_SHA256) == cluster_tools::build_info::MATCH_SCHEMA_SHA256,
    "the cluster_tools package was made from another order schema than this file reads: check the offsets below, then "
    "write tests/golden/match_frames.inc again");
constexpr std::size_t STAMPS_END = codec::MESSAGE_HEADER_LENGTH + 28; // through sentAtUs

std::int64_t readI64(const std::uint8_t *p)
{
    std::int64_t v = 0;
    std::memcpy(&v, p, sizeof(v)); // little-endian hosts only, like the library's codecs
    return v;
}

Frame make(std::string text, FrameType type)
{
    return Frame{ std::make_shared<const std::string>(std::move(text)), type };
}

const std::vector<std::string> HISTORY_PARTS = { "tape", "candles", "ticker" };

}

const char *nameOf(FrameType type) noexcept
{
    switch (type)
    {
        case FrameType::BOOK_SNAPSHOT: return "BOOK_SNAPSHOT";
        case FrameType::BOOK_DELTA: return "BOOK_DELTA";
        case FrameType::SUBSCRIPTION_CONFIRMED: return "SUBSCRIPTION_CONFIRMED";
        case FrameType::PONG: return "PONG";
        case FrameType::TRADES_BATCH: return "TRADES_BATCH";
        case FrameType::TICKER_STATS: return "TICKER_STATS";
        case FrameType::TICKERS: return "TICKERS";
        case FrameType::CANDLE_HISTORY: return "CANDLE_HISTORY";
        case FrameType::CANDLE_UPDATE: return "CANDLE_UPDATE";
        case FrameType::ERROR: break;
        case FrameType::COUNT: break;
    }
    return "ERROR";
}

BookStamps readBookStamps(const std::uint8_t *payload, std::size_t length) noexcept
{
    BookStamps s;
    if (nullptr == payload || length < STAMPS_END)
    {
        return s;
    }
    const std::uint8_t *block = payload + codec::MESSAGE_HEADER_LENGTH;
    s.sentAtUs = readI64(block + 20);
    return s;
}

BookCore::BookCore(BookCoreSettings settings, ServedMarkets &served, MdStats &stats,
    std::function<std::int64_t()> wallClockUs) :
    m_settings(std::move(settings)), m_served(served), m_stats(stats), m_wallClockUs(std::move(wallClockUs))
{
    for (const int id : m_settings.expectedMarkets)
    {
        if (ServedMarkets::valid(id))
        {
            market(id).status.expected = true;
        }
    }
}

bool BookCore::served(std::int64_t marketId) const noexcept
{
#ifdef MD_NC_NO_SERVED_SET_CHECK
    return ServedMarkets::valid(marketId); // control build only (never published): served before anything of it arrived
#else
    return m_served.has(marketId);
#endif
}

MdMarketStatus BookCore::statusOf(int marketId) const noexcept
{
    MdMarketStatus s = market(marketId).status;
    s.added = !s.expected && served(marketId);
    s.inDoubt = market(marketId).unreadableSeen != m_unreadable;
    return s;
}

MdBookState BookCore::bookState(int marketId, std::int64_t nowNs) const noexcept
{
    return mdBookState(statusOf(marketId), nowNs, m_settings.bounds);
}

void BookCore::refreshLadderFacts(int marketId, std::int64_t nowNs)
{
    const fwd::BookLadder &l = market(marketId).ladder;
    MdMarketStatus &s = market(marketId).status;
    s.lastFullBookNs = l.hasSnapshot() ? nowNs - l.snapshotAgeNs(nowNs) : -1; // the ladder keeps the one clock of its book
    s.everSnapshot = s.everSnapshot || l.hasSnapshot();
    s.ladderOk = l.hasSnapshot() && fwd::LadderState::BROKEN != l.state();
    s.empty = 0 == l.bidCount() && 0 == l.askCount();
}

void BookCore::onSessionUp(std::int64_t)
{
    m_sessionUp = true;
}

void BookCore::onSessionLeader(std::int64_t)
{
    m_stats.sessionsEnded.fetch_add(1, std::memory_order_relaxed);
    m_lastHeartbeatNs = -1; // the new leader proves itself with a frame of its own
    m_lastMeFrameNs = -1;
}

void BookCore::onSessionEnd(std::int64_t nowNs)
{
    m_stats.sessionsEnded.fetch_add(1, std::memory_order_relaxed);
    m_sessionUp = false;
    m_lastHeartbeatNs = -1;
    m_lastMeFrameNs = -1;
    m_unknownStreamVersion = -1; // the next session's stream speaks for itself
    resetBooks(nowNs);
}

void BookCore::resetBooks(std::int64_t nowNs)
{
    m_lastStreamNs = -1;
    for (int id = 1; id <= MAX_MARKET_ID; ++id)
    {
        Market &m = market(id);
        m.ladder.reset(nowNs);
        refreshLadderFacts(id, nowNs);
        if (served(id) && Sent::STALE_EMPTY != m.sent)
        {
            emitStale(id, nowNs);
        }
    }
}

std::int64_t BookCore::onEgress(const std::uint8_t *payload, std::size_t length, std::int64_t frameTerm,
    std::int64_t sessionTerm, std::int64_t nowNs)
{
    m_stats.lastEgressNs.store(nowNs, std::memory_order_relaxed);
    codec::Header h;
    if (!codec::readHeader(payload, length, h) || codec::MATCH_SCHEMA_ID != h.schemaId)
    {
        m_stats.dropped.fetch_add(1, std::memory_order_relaxed);
        return 0;
    }
    if (frameTerm >= sessionTerm)
    {
        // the version the ME speaks, dropped templates included: one this build does not read turns readiness red
        m_unknownVersion = codec::MATCH_VERSION == h.version ? -1 : static_cast<std::int32_t>(h.version);
    }
#ifndef MD_NC_HEARTBEAT_ONLY_LIVENESS
    if (codec::MATCH_VERSION == h.version && frameTerm >= sessionTerm)
    {
        m_lastMeFrameNs = nowNs; // any frame of this session's term is the ME alive (heartbeats stop under traffic)
    }
#endif
    if (codec::T_CLUSTER_HEARTBEAT != h.templateId)
    {
#ifdef MD_NC_BOOK_FROM_SESSION
        // control build only (never published): a book frame on the session egress is taken too
        if (codec::T_BOOK_SNAPSHOT == h.templateId && codec::decodeBookSnapshot(payload, length, h, m_frame))
        {
            onBookFrame(m_frame, payload, length, nowNs);
        }
#endif
        // counted and dropped before any field is read
        m_stats.dropped.fetch_add(1, std::memory_order_relaxed);
        return 0;
    }
    if (codec::MATCH_VERSION != h.version)
    {
        m_stats.schemaRefused.fetch_add(1, std::memory_order_relaxed); // never decoded by guess
        return 0;
    }
    std::int64_t epoch = 0;
    if (codec::decodeHeartbeatEpoch(payload, length, h, epoch))
    {
        m_stats.heartbeats.fetch_add(1, std::memory_order_relaxed);
        m_lastHeartbeatNs = nowNs;
        m_lastMeFrameNs = nowNs; // a heartbeat of any term is the ME alive
        m_meEpoch = epoch;
    }
    if (0 == epoch || frameTerm < sessionTerm)
    {
        return 0;
    }
    if (epoch != m_bookEpoch)
    {
        m_bookEpoch = epoch; // another genesis: what the old exchange sent says nothing about this one
        m_bookSeen = false;
    }
    return epoch;
}

void BookCore::onMarketDataTerm(std::int64_t nowNs)
{
#ifndef MD_NC_NO_TERM_RESET
    for (Market &m : m_markets)
    {
        m.ladder.reset(nowNs); // always: the new sender's versions may start below the ones held
    }
    if (m_lastStreamNs >= 0) // else no book was shown, and nobody is told so twice
    {
        m_stats.termResets.fetch_add(1, std::memory_order_relaxed);
        resetBooks(nowNs);
    }
#else
    (void)nowNs;
#endif
}

void BookCore::unreadable()
{
#ifndef MD_NC_UNREADABLE_ONLY_COUNTED
    m_unreadable++;
#endif
}

void BookCore::onMarketDataRefused(std::int32_t version)
{
    unreadable();
    if (version < 0)
    {
        m_stats.streamDropped.fetch_add(1, std::memory_order_relaxed);
        return;
    }
    m_unknownStreamVersion = version;
    m_stats.schemaRefused.fetch_add(1, std::memory_order_relaxed); // never decoded by guess, its term included
}

void BookCore::onMarketData(const std::uint8_t *payload, std::size_t length, std::int64_t nowNs)
{
    codec::Header h;
    if (!codec::readHeader(payload, length, h))
    {
        unreadable();
        m_stats.streamDropped.fetch_add(1, std::memory_order_relaxed);
        return;
    }
    m_unknownStreamVersion = -1;
    m_lastStreamNs = nowNs;
    m_stats.lastStreamNs.store(nowNs, std::memory_order_relaxed);
    if (codec::T_LAST_TRADE == h.templateId)
    {
        m_stats.lastTrades.fetch_add(1, std::memory_order_relaxed);
        return;
    }
    if (codec::T_BOOK_SNAPSHOT != h.templateId && codec::T_BOOK_DELTA != h.templateId)
    {
        unreadable();
        m_stats.streamDropped.fetch_add(1, std::memory_order_relaxed); // no field of it read
        return;
    }
    if (codec::T_BOOK_SNAPSHOT == h.templateId)
    {
        codec::decodeBookSnapshot(payload, length, h, m_frame);
    }
    else
    {
        codec::decodeBookDelta(payload, length, h, m_frame);
    }
    onBookFrame(m_frame, payload, length, nowNs);
}

void BookCore::onBookFrame(const fwd::BookFrame &f, const std::uint8_t *payload, std::size_t length, std::int64_t nowNs)
{
    if (!f.marketReadable)
    {
        unreadable();
        m_stats.malformedNoMarket.fetch_add(1, std::memory_order_relaxed);
        return;
    }
    if (!ServedMarkets::valid(f.marketId))
    {
        if (fwd::Malformed::NONE != f.malformed)
        {
            unreadable(); // what it names cannot be believed either
        }
        m_stats.foreignMarket.fetch_add(1, std::memory_order_relaxed);
        return;
    }
    const int id = f.marketId;
    m_served.add(id); // a market the ME added while this process runs
    m_bookSeen = true;
    Market &m = market(id);
    const fwd::LadderOutcome outcome = m.ladder.apply(f, nowNs);
    (f.snapshot ? m_stats.snapshots : m_stats.deltas).fetch_add(1, std::memory_order_relaxed);
    noteInput(id, nowNs);
    refreshLadderFacts(id, nowNs);
#ifdef MD_NC_NO_CHAIN_CHECK
    // control build only (never published): every decoded delta is sent, whatever the ladder made of it
    if (!f.snapshot && fwd::LadderOutcome::DELTA_APPLIED != outcome)
    {
        if (fwd::LadderOutcome::BROKE == outcome)
        {
            m_stats.breaks.fetch_add(1, std::memory_order_relaxed);
        }
        emit(id, make(renderBookDelta(id, f, readBookStamps(payload, length)), FrameType::BOOK_DELTA));
        return;
    }
#endif
    switch (outcome)
    {
        case fwd::LadderOutcome::SNAPSHOT_APPLIED:
        case fwd::LadderOutcome::UNVERSIONED: // version 0 and no level: a listed market no command has touched
            m.unreadableSeen = m_unreadable;
            m.stamps = readBookStamps(payload, length);
            emit(id, make(renderBookSnapshot(id, &m.ladder, m.ladder.version(),
                m.stamps.sentAtUs, false), FrameType::BOOK_SNAPSHOT));
            m.sent = Sent::FRESH;
            return;
        case fwd::LadderOutcome::DELTA_APPLIED:
            m.stamps = readBookStamps(payload, length);
            emit(id, make(renderBookDelta(id, f, m.stamps), FrameType::BOOK_DELTA));
            m.sent = Sent::FRESH;
            return;
        case fwd::LadderOutcome::BROKE:
            m_stats.breaks.fetch_add(1, std::memory_order_relaxed);
            emitStale(id, nowNs);
            return;
        case fwd::LadderOutcome::IGNORED:
            return; // a delta without a chain is never sent
        case fwd::LadderOutcome::OLD:
            m_stats.oldFrames.fetch_add(1, std::memory_order_relaxed);
            return; // from before the book held: nothing changed, nobody is told
    }
}

Frame BookCore::snapshotFrame(int id, std::int64_t nowNs, Sent *kind) const
{
    const Market &m = market(id);
    const fwd::BookLadder &l = m.ladder;
    const MdBookState state = bookState(id, nowNs);
    const bool fresh = MdBookState::FRESH == state;
    const bool levels = fwd::LadderState::OK == l.state();
    if (nullptr != kind)
    {
        *kind = fresh ? Sent::FRESH : levels ? Sent::STALE_LEVELS : Sent::STALE_EMPTY;
    }
    return make(renderBookSnapshot(id, levels ? &l : nullptr, l.version(), m.stamps.sentAtUs, !fresh),
        FrameType::BOOK_SNAPSHOT);
}

void BookCore::emitStale(int id, std::int64_t nowNs)
{
    Market &m = market(id);
    const fwd::BookLadder &l = m.ladder;
    const bool levels = fwd::LadderState::OK == l.state();
    emit(id, make(renderBookSnapshot(id, levels ? &l : nullptr, l.version(), m.stamps.sentAtUs, true),
        FrameType::BOOK_SNAPSHOT));
    m.sent = levels ? Sent::STALE_LEVELS : Sent::STALE_EMPTY;
    (void)nowNs;
}

void BookCore::emit(int id, const Frame &frame)
{
    for (const std::uint64_t connId : market(id).subscribers)
    {
        const auto it = m_conns.find(connId);
        if (m_conns.end() != it)
        {
            send(it->second, frame);
        }
    }
}

void BookCore::noteInput(int id, std::int64_t nowNs)
{
    if (market(id).subscribers.empty())
    {
        return; // nothing is owed to anyone
    }
    std::int64_t none = -1;
    m_stats.inputMarkNs.compare_exchange_strong(none, nowNs, std::memory_order_acq_rel);
}

void BookCore::send(Conn &conn, const Frame &frame)
{
    if (conn.outlet && conn.outlet->offer(frame))
    {
        m_stats.queued[static_cast<std::size_t>(frame.type)].fetch_add(1, std::memory_order_relaxed);
    }
}

int BookCore::doWork(std::int64_t nowNs)
{
    int work = 0;
    std::int64_t stale = 0;
    for (int id = 1; id <= MAX_MARKET_ID; ++id)
    {
        if (!served(id))
        {
            continue;
        }
        Market &m = market(id);
        refreshLadderFacts(id, nowNs);
        const bool fresh = MdBookState::FRESH == bookState(id, nowNs);
        stale += !fresh && mdBookRequired(statusOf(id)) ? 1 : 0;
        if (!fresh && Sent::FRESH == m.sent)
        {
            emitStale(id, nowNs);
            work++;
        }
    }
    m_stats.booksStale.store(stale, std::memory_order_relaxed);
    return work + tradeWork(nowNs);
}

int BookCore::tradeWork(std::int64_t nowNs)
{
    if (nullptr == m_trades)
    {
        return 0;
    }
    int work = 0;
    if (m_trades->takeStart())
    {
        // the trade path started: every connection gets a fresh initial state, TICKERS included
        m_tradesLive = true;
        for (auto &kv : m_conns)
        {
            if (0 != kv.second.market)
            {
                initialState(kv.first, kv.second, nowNs);
            }
            else
            {
                send(kv.second, m_trades->tickers());
            }
        }
        work++;
    }
    if (!m_tradesLive)
    {
        return work;
    }
    for (const auto &out : m_trades->flushDue(nowNs))
    {
        noteInput(out.first, nowNs);
        emit(out.first, out.second);
        work++;
    }
    if (const std::optional<Frame> tickers = m_trades->tickersDue(nowNs))
    {
        for (auto &kv : m_conns)
        {
            send(kv.second, *tickers);
        }
        work++;
    }
    return work;
}

void BookCore::open(std::uint64_t connId, std::shared_ptr<Outlet> outlet)
{
    Conn &conn = m_conns[connId] = Conn{ std::move(outlet), 0 };
    if (tradesLive())
    {
        send(conn, m_trades->tickers()); // the handshake TICKERS, before any subscribe
    }
}

void BookCore::initialState(std::uint64_t, Conn &conn, std::int64_t nowNs)
{
    if (!tradesLive())
    {
        send(conn, snapshotFrame(conn.market, nowNs, nullptr));
#ifdef MD_NC_EMPTY_SERIES
        // control build only (never published): empty series in place of the history the service does not have
        send(conn, make(renderTradesBatch(conn.market, {}, m_wallClockUs()), FrameType::TRADES_BATCH));
        send(conn, make(renderCandleHistory(conn.market, "1m", {}), FrameType::CANDLE_HISTORY));
        return;
#endif
        // the trade path has not started (the market history was down at the start): the tape, the candles and the
        // ticker do not exist, and an empty series is never sent as if it were whole
        send(conn, make(renderError("HISTORY_UNAVAILABLE", "the market history is not available: no tape, candles or "
            "ticker", HISTORY_PARTS), FrameType::ERROR));
        return;
    }
    send(conn, m_trades->tickerStats(conn.market));
    send(conn, m_trades->tickers());
    send(conn, snapshotFrame(conn.market, nowNs, nullptr));
    send(conn, m_trades->tape(conn.market));
    send(conn, m_trades->candleHistory(conn.market));
}

void BookCore::subscribe(std::uint64_t connId, std::int64_t marketId, std::int64_t nowNs)
{
    const auto it = m_conns.find(connId);
    if (m_conns.end() == it)
    {
        return;
    }
    Conn &conn = it->second;
    // an id 1..500 nothing arrived for yet is taken too, and stays outside the served set: its initial state is the empty
    // book marked stale, and its first frame reaches this subscription
    if (!ServedMarkets::valid(marketId))
    {
        send(conn, make(renderError("UNKNOWN_MARKET", "market " + std::to_string(marketId) + " is not served here"),
            FrameType::ERROR));
        return;
    }
    const int id = static_cast<int>(marketId);
    if (0 != conn.market)
    {
        std::vector<std::uint64_t> &old = market(conn.market).subscribers;
        old.erase(std::remove(old.begin(), old.end(), connId), old.end());
    }
    conn.market = id;
    market(id).subscribers.push_back(connId);
    send(conn, make(renderSubscribed(id), FrameType::SUBSCRIPTION_CONFIRMED));
    initialState(connId, conn, nowNs);
}

void BookCore::refresh(std::uint64_t connId, std::int64_t marketId, std::int64_t nowNs)
{
    const auto it = m_conns.find(connId);
    if (m_conns.end() == it)
    {
        return;
    }
    Conn &conn = it->second;
    if (0 == conn.market || conn.market != marketId)
    {
        send(conn, make(renderError("NOT_SUBSCRIBED", "refresh names market " + std::to_string(marketId) +
            "; this connection is subscribed to " + (0 == conn.market ? std::string("none") : std::to_string(conn.market))),
            FrameType::ERROR));
        return;
    }
    initialState(connId, conn, nowNs);
}

void BookCore::ping(std::uint64_t connId)
{
    const auto it = m_conns.find(connId);
    if (m_conns.end() != it)
    {
        send(it->second, make(renderPong(m_wallClockUs()), FrameType::PONG));
    }
}

void BookCore::badRequest(std::uint64_t connId, const std::string &message)
{
    const auto it = m_conns.find(connId);
    if (m_conns.end() != it)
    {
        send(it->second, make(renderError("BAD_REQUEST", message), FrameType::ERROR));
    }
}

void BookCore::rateLimited(std::uint64_t connId, const std::string &message)
{
    const auto it = m_conns.find(connId);
    if (m_conns.end() != it)
    {
        send(it->second, make(renderError("RATE_LIMITED", message), FrameType::ERROR));
    }
}

void BookCore::resync(std::uint64_t connId, std::int64_t nowNs)
{
    const auto it = m_conns.find(connId);
    if (m_conns.end() == it)
    {
        return;
    }
    m_stats.resyncs.fetch_add(1, std::memory_order_relaxed);
    it->second.outlet->resyncBegins();
    if (0 != it->second.market)
    {
        initialState(connId, it->second, nowNs);
    }
    else if (tradesLive())
    {
        send(it->second, m_trades->tickers());
    }
}

void BookCore::gone(std::uint64_t connId)
{
    const auto it = m_conns.find(connId);
    if (m_conns.end() == it)
    {
        return;
    }
    if (0 != it->second.market)
    {
        std::vector<std::uint64_t> &subs = market(it->second.market).subscribers;
        subs.erase(std::remove(subs.begin(), subs.end(), connId), subs.end());
    }
    m_conns.erase(it);
    bool anySubscriber = false;
    for (const Market &m : m_markets)
    {
        anySubscriber = anySubscriber || !m.subscribers.empty();
    }
    if (!anySubscriber)
    {
        m_stats.inputMarkNs.store(-1, std::memory_order_release); // what was owed left with its subscribers
    }
}

void BookCore::fillStatus(Status &s) const
{
    s.mdSessionUp = m_sessionUp;
    s.mdLastHeartbeatNs = m_lastHeartbeatNs;
    s.mdLastMeFrameNs = m_lastMeFrameNs;
    s.mdLastStreamNs = m_lastStreamNs;
    s.mdUnknownVersion = m_unknownVersion >= 0 ? m_unknownVersion : m_unknownStreamVersion;
    s.mdMeEpoch = m_meEpoch;
    for (std::size_t i = 0; i < m_markets.size(); ++i)
    {
        s.mdMarkets[i] = statusOf(static_cast<int>(i) + 1);
    }
}

}}}
