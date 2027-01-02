#ifndef GATEWAY_MARKETDATA_BOOK_CORE_H
#define GATEWAY_MARKETDATA_BOOK_CORE_H

#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <unordered_map>
#include <vector>

#include "cluster_tools/domain/forwarder/BookLadder.h"
#include "cluster_tools/domain/forwarder/MarketData.h"

#include "gateway/common/Readiness.h"
#include "gateway/common/Status.h"

#include "BookFrames.h"
#include "ServedMarkets.h"

// BookCore - the book side of oe-marketdata, owned by the duty thread: the ME session's egress and its market data
// stream go in, the public book frames and the subscriptions come out. Pure: no Aeron, no socket, no wall clock of its own (the
// duty cycle hands in the monotonic time, the PONG time comes from an injected clock), so the tests drive it with the
// engine's golden bytes.
//
// Session egress. Only 21 ClusterHeartbeat of the order schema (id 1, exactly the library's version) is decoded: the
// liveness of the ME session and its meEpoch. Every other frame is counted by its template and dropped after the 8-byte
// message header, before any field is read; a book frame has no business there and is dropped the same way. Liveness
// (readiness me_session): a ClusterHeartbeat, or any order-schema frame of the current term and version.
//
// Market data stream. The leader sends 22 BookSnapshot, 25 BookDelta and 30 LastTrade there, each with its leadership
// term and meEpoch. Which frames count is decided in one place, the library's reader (MarketDataStream.h): nothing is
// read before a heartbeat of the CURRENT session has named the epoch, nothing of an ended term or of another epoch
// arrives here, and a new term is announced before its first frame, so frames of two leaders never meet in one ladder.
// 30 is counted and not used (the tape and the tickers come from the ME journal), any other template is dropped and
// counted. The ME repeats the full book of every listed market each 10 s, also of one nobody has used (version 0, no
// level): a market's own full books are what keeps it fresh, nothing else.
//
// On both, a frame of another order-schema version is refused, never decoded by guess, and turns readiness red
// (match_version) until a frame of this version arrives there. Each market has its own cluster-tools BookLadder (20
// levels per side). MD_EXPECTED_MARKETS is a minimum: a readable book frame of another id 1..500 makes
// that market served from this frame on (ServedMarkets.h). One outside 1..500 is counted as foreign before reaching a
// ladder or a client.
//
// Book frames. A snapshot the ladder applied goes to the market's subscribers as BOOK_SNAPSHOT; a delta it applied as
// BOOK_DELTA (the ME's own changes and versions). A delta the ladder ignores (no chain) is never sent, nor a frame
// older than the book it holds. When the book stops being fresh (a chain break, the ME session's end, no full book
// within MD_BOOK_STALE_MS) the subscribers get one BOOK_SNAPSHOT with "stale":true: with the ladder's
// levels while it is OK, with none once the ladder cannot prove its state. The next snapshot clears it. Freshness is
// the one rule readiness uses (Readiness.h mdBookState).
//
// Subscriptions (the rule match-gateway had): one market per connection; `subscribe` replaces it; there is no
// unsubscribe. Any market id 1..500 may be named, any other is UNKNOWN_MARKET. One nothing arrived for yet
// gets what an expected market without a snapshot gets, an empty book with "stale":true, and its first frame follows
// on the same subscription. The subscription does not make it a served market. A new connection gets the
// all-market TICKERS at once, before any subscribe. On subscribe:
// SUBSCRIPTION_CONFIRMED, then the initial state: the market's TICKER_STATS, the all-market TICKERS, the book
// snapshot, the recent tape (TRADES_BATCH) and the 1m CANDLE_HISTORY. `refresh` (and a resync after a queue bound)
// sends the initial state again. Every frame of a connection leaves in the order this thread queued it, so live
// frames wait behind the initial state.
// Before the trade path started (TradeCore: the market history was down at the start) the tape, the candles and the
// ticker do not exist: the initial state is the book snapshot and one ERROR HISTORY_UNAVAILABLE naming the parts it
// stands for (tape, candles, ticker), and a new connection gets no TICKERS. An empty series is never sent as if it were
// whole. When the trade path starts, every connection gets a fresh initial state (TICKERS alone while it has no
// market). Live trade frames (TradeCore's flush) go to the market's subscribers, TICKERS to every connection.

namespace openexchange { namespace gateway { namespace marketdata {

class TradeCore;

// The order schema this build reads. Its version number (15) does not name one layout, and a frame carries nothing but
// that number, so the file itself is held here: BookCore.cpp does not compile against a library made from another one.
inline constexpr const char *MARKET_DATA_ORDER_SCHEMA_SHA256 =
    "cfb6999df53a4ae766f6da65d70ad8f6a2643daf904b3ab9e3366609c8fc5bc1";


enum class FrameType : std::uint8_t
{
    BOOK_SNAPSHOT,
    BOOK_DELTA,
    SUBSCRIPTION_CONFIRMED,
    PONG,
    ERROR,
    TRADES_BATCH,
    TICKER_STATS,
    TICKERS,
    CANDLE_HISTORY,
    CANDLE_UPDATE,
    COUNT
};
const char *nameOf(FrameType type) noexcept;

struct Frame
{
    std::shared_ptr<const std::string> text;
    FrameType type = FrameType::ERROR;
};

// One client connection as the duty thread sees it. offer() never blocks.
class Outlet
{
public:
    virtual ~Outlet() = default;
    // Queues one frame; false = not queued (the connection hit its queue bound and waits for a resync, or it is gone).
    virtual bool offer(const Frame &frame) = 0;
    // The fresh initial state of a resync follows: queue it although a resync was pending.
    virtual void resyncBegins() = 0;
};

// The counters of the book side, written by the duty thread (relaxed) and read by the admin thread.
struct MdStats
{
    std::atomic<std::uint64_t> snapshots{ 0 };          // md_book_frames_total{template="22"}
    std::atomic<std::uint64_t> deltas{ 0 };             // md_book_frames_total{template="25"}
    std::atomic<std::uint64_t> heartbeats{ 0 };
    std::atomic<std::uint64_t> breaks{ 0 };             // md_book_breaks_total
    std::atomic<std::uint64_t> foreignMarket{ 0 };      // md_foreign_market_frames_total
    std::atomic<std::uint64_t> malformedNoMarket{ 0 };
    std::atomic<std::uint64_t> staleTerm{ 0 };          // market data frames of an ended ME term (the reader's count)
    std::atomic<std::uint64_t> streamReconnects{ 0 };   // sessions reopened because an old leader had opened them
    std::atomic<std::uint64_t> streamRenewals{ 0 };     // new subscriptions over a silent stream, the session kept
    std::atomic<std::uint64_t> streamSubscribeFailures{ 0 }; // the client's count; it tries again by itself
    std::atomic<std::uint64_t> oldFrames{ 0 };          // book frames from before the book held (the ladder's verdict)
    std::atomic<std::uint64_t> otherEpoch{ 0 };         // market data frames of another meEpoch (the reader's count)
    std::atomic<std::uint64_t> lastTrades{ 0 };         // 30 LastTrade, not used here
    std::atomic<std::uint64_t> streamDropped{ 0 };      // any other template on the market data stream
    std::atomic<std::uint64_t> termResets{ 0 };         // a new leader term emptied the ladders
    std::atomic<std::uint64_t> schemaRefused{ 0 };      // order-schema frames of another version
    std::atomic<std::uint64_t> dropped{ 0 };            // session egress that is no heartbeat
    std::atomic<std::int64_t> lastEgressNs{ -1 };       // md_egress_age_ms
    std::atomic<std::int64_t> lastStreamNs{ -1 };       // md_market_data_age_ms: the last accepted frame
    std::atomic<std::int64_t> booksStale{ 0 };          // md_books_stale (markets book_fresh is judged on, not fresh)
    std::atomic<std::uint64_t> sessionsEnded{ 0 };
    std::atomic<std::uint64_t> resyncs{ 0 };            // md_ws_resyncs_total
    // clients_served: the monotonic time of the oldest source input (a book frame or a trade flush of a market with a
    // subscriber) that no finished write has followed yet; -1 none. Set here, cleared by the I/O side (MdWsServer).
    std::atomic<std::int64_t> inputMarkNs{ -1 };
    std::array<std::atomic<std::uint64_t>, static_cast<std::size_t>(FrameType::COUNT)> queued{};
};

struct BookCoreSettings
{
    std::vector<int> expectedMarkets;
    MarketDataReadyBounds bounds;
};

class BookCore
{
public:
    // `served`: the process's set, holding at least the expected markets; outlives this.
    BookCore(BookCoreSettings settings, ServedMarkets &served, MdStats &stats, std::function<std::int64_t()> wallClockUs);
    // The trade side (the duty thread's). Null: no trade path (the initial state is the book and HISTORY_UNAVAILABLE).
    void attachTrades(TradeCore *trades) noexcept { m_trades = trades; }

    // ---- the ME session (the duty thread)
    void onSessionUp(std::int64_t nowNs);
    // The session has a new leader: it proves itself with a frame of its own. The books are the stream's matter.
    void onSessionLeader(std::int64_t nowNs);
    // The session closed: every ladder empties and heals on the next snapshot.
    void onSessionEnd(std::int64_t nowNs);
    // One session egress message: `frameTerm` is the term stamped on it, `sessionTerm` the client's current one.
    // Returns the meEpoch of a ClusterHeartbeat of the current term, else 0 (0 also while the ME has no genesis).
    std::int64_t onEgress(const std::uint8_t *payload, std::size_t length, std::int64_t frameTerm,
        std::int64_t sessionTerm, std::int64_t nowNs);

    // ---- the market data stream (MarketDataFeed.h; the library's reader has applied the epoch and term rules)
    // Another session, leader term or epoch begins: no ladder keeps anything.
    void onMarketDataTerm(std::int64_t nowNs);
    // One frame of the current epoch and term, this build's schema and version, the message header first.
    void onMarketData(const std::uint8_t *payload, std::size_t length, std::int64_t nowNs);
    // A frame this build cannot read: `version` when only its order schema version is another one, else -1. It names no
    // market, so book_fresh fails until every market has had a full book after it; the books themselves are served on.
    void onMarketDataRefused(std::int32_t version);
    // Whether the ME has a market: a book frame arrived in this epoch. The ME repeats the book of every listed market,
    // so from here on silence means the stream is lost. An exchange without a market sends nothing.
    bool bookSeen() const noexcept { return m_bookSeen; }
    // Whether this service was told to expect a market (MD_EXPECTED_MARKETS).
    bool marketExpected() const noexcept { return !m_settings.expectedMarkets.empty(); }
    // The meEpoch of the last heartbeat; 0 = none yet.
    std::int64_t meEpoch() const noexcept { return m_meEpoch; }

    // ---- the clients (commands from the I/O side, in arrival order)
    void open(std::uint64_t connId, std::shared_ptr<Outlet> outlet);
    void subscribe(std::uint64_t connId, std::int64_t marketId, std::int64_t nowNs);
    void refresh(std::uint64_t connId, std::int64_t marketId, std::int64_t nowNs);
    void ping(std::uint64_t connId);
    void badRequest(std::uint64_t connId, const std::string &message);
    void rateLimited(std::uint64_t connId, const std::string &message); // ERROR RATE_LIMITED
    void resync(std::uint64_t connId, std::int64_t nowNs); // the connection drained after its queue bound
    void gone(std::uint64_t connId);

    // Stale transitions by age, the trade path's start, its flushes and TICKERS; returns the work done.
    int doWork(std::int64_t nowNs);

    void fillStatus(Status &status) const;
    bool served(std::int64_t marketId) const noexcept;
    MdBookState bookState(int marketId, std::int64_t nowNs) const noexcept;
    std::size_t connections() const noexcept { return m_conns.size(); }

private:
    enum class Sent : std::uint8_t
    {
        NONE,
        FRESH,
        STALE_LEVELS,
        STALE_EMPTY
    };
    struct Market
    {
        cluster_tools::domain::forwarder::BookLadder ladder;
        MdMarketStatus status;
        BookStamps stamps;
        std::uint64_t unreadableSeen = 0; // m_unreadable at its last full book
        Sent sent = Sent::NONE;
        std::vector<std::uint64_t> subscribers;
    };
    struct Conn
    {
        std::shared_ptr<Outlet> outlet;
        int market = 0; // 0 = none
    };

    void onBookFrame(const cluster_tools::domain::forwarder::BookFrame &frame, const std::uint8_t *payload,
        std::size_t length, std::int64_t nowNs);
    void resetBooks(std::int64_t nowNs);
    void unreadable(); // a frame that names no market could not be read: every book is in doubt
    void emit(int marketId, const Frame &frame);
    void noteInput(int marketId, std::int64_t nowNs); // a source input for a market with a subscriber
    void emitStale(int marketId, std::int64_t nowNs);
    Frame snapshotFrame(int marketId, std::int64_t nowNs, Sent *kind) const;
    void initialState(std::uint64_t connId, Conn &conn, std::int64_t nowNs);
    bool tradesLive() const noexcept { return nullptr != m_trades && m_tradesLive; }
    int tradeWork(std::int64_t nowNs);
    void send(Conn &conn, const Frame &frame);
    Market &market(int marketId) { return m_markets[static_cast<std::size_t>(marketId - 1)]; }
    const Market &market(int marketId) const { return m_markets[static_cast<std::size_t>(marketId - 1)]; }
    void refreshLadderFacts(int marketId, std::int64_t nowNs);
    MdMarketStatus statusOf(int marketId) const noexcept;

    BookCoreSettings m_settings;
    ServedMarkets &m_served;
    MdStats &m_stats;
    std::function<std::int64_t()> m_wallClockUs;
    cluster_tools::domain::forwarder::BookFrame m_frame; // decode scratch (large: kept out of the stack)
    std::array<Market, MD_MARKET_SLOTS> m_markets{};
    std::unordered_map<std::uint64_t, Conn> m_conns;
    TradeCore *m_trades = nullptr;
    bool m_tradesLive = false; // the trade path started and every connection had its fresh initial state
    bool m_sessionUp = false;
    std::int64_t m_lastHeartbeatNs = -1;
    std::int64_t m_lastMeFrameNs = -1; // the session's liveness (readiness me_session): any ME frame of it
    std::int32_t m_unknownVersion = -1; // the order schema version of the last frame when this build does not read it
    std::int32_t m_unknownStreamVersion = -1; // the same of the market data stream
    std::int64_t m_meEpoch = 0; // of the last heartbeat
    std::int64_t m_bookEpoch = 0; // the last epoch a heartbeat of the current term named: m_bookSeen speaks of it
    std::int64_t m_lastStreamNs = -1; // the last accepted market data frame of this session
    bool m_bookSeen = false;
    std::uint64_t m_unreadable = 0; // frames that could not be read and name no market
};

// The 22 / 25 root field the library's BookFrame does not carry, read at its schema offset from a frame the codec accepted
// (order schema v15: leadershipTermId 0, meEpoch 8, marketId 16, sentAtUs 20).
BookStamps readBookStamps(const std::uint8_t *payload, std::size_t length) noexcept;

}}}

#endif
