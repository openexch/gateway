#ifndef GATEWAY_STREAM_STREAM_CORE_H
#define GATEWAY_STREAM_STREAM_CORE_H

#include <array>
#include <atomic>
#include <cstdint>
#include <deque>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <unordered_map>
#include <variant>
#include <vector>

#include "cluster_tools/runtime/LogRing.h"

#include "gateway/common/EventFollower.h"
#include "gateway/common/SessionParts.h"
#include "gateway/common/SnapshotStitch.h"
#include "gateway/common/Wire.h"

// StreamCore - everything oe-stream knows, owned by the duty thread (st-duty) and touched by no other thread: the event
// window and its watermark, the gap and replay machine, the per-user caches, the stitch of a snapshot with the stream,
// the resume rules, the per-connection outbound queues and the router. Pure: no Aeron, no socket, no clock of its own.
// The core session feeds it (onRegistered, onLiveOrderEvent, onLiveBalance, onAdmission, onOutcome), it asks the core
// through a QueryPort, and it hands frames to each connection's Outlet (the I/O side). Nothing here blocks.
//
// The event window, its watermark W, gaps and their replay, the overrun and the head probe are an EventFollower
// (gateway/common/EventFollower.h; the rules are written there): every event up to W was received (live or replayed)
// and routed. A gap that fills is only delay for the clients. At an overrun the stream sends every connection `resync`
// and re-reads each connected user's open orders through the budget, oldest connection first.
//
// Per-user cache. While a user has a connection, and for `userLingerMs` after the last one closed, the stream keeps the
// user's open orders (built from one snapshot and the events after it) and balances (one UserBalances reply and the
// lines after it). A second connection or a quick reconnect is answered from it with no core query. Every cache is
// dropped at a new registration: derived state never outlives the session it came from.
//
// The stitch (a cache miss) is a SnapshotStitch (gateway/common/SnapshotStitch.h; the fold rules are written there):
// RequestOrderSnapshot page by page until nextOrderId is 0, then the window events of the span folded into the pages.
// The snapshot frame carries the result and asOf.eventSeq S; the FILL events of the folded span follow as `fill` frames,
// and the user's events above S follow as live frames. The stitch waits while a gap is open and starts again when the
// window lost an event of the span. No page is read before the first head probe has set the watermark (the span could
// not be checked against the window).
//
// Balances have no sequence: a line that arrives while the UserBalances read is in flight is older than its reply and is
// discarded; a line after the reply is newer and applies. This relies on the core's per-session egress keeping ORIGIN and
// BROADCAST frames in apply order (one queue per session; the balance race of the T1 suite tests it). A connection that
// already shows balances gets such a line all the same: it is newer than what it shows, and the snapshot is newer still.
// Lost lines cannot be replayed. When order events were lost (the follower's onHole, every gap and overrun included)
// the kept balances are void: each connected user's are read again and sent as a snapshot, through the same paced queues
// as every other read, and a connection opened meanwhile waits for that read. The same goes, once, for balances read
// before the first eventSeq was known: a loss before it could not show.
// NOT covered: a balance line lost with no order event lost beside it (a deposit, a withdrawal, or a line whose event
// did arrive). It leaves no sign: the amount stays wrong, on screen and in the cache, until the asset's next line or the
// next read. Closing that needs a sequence on the balance lines of the core.
//
// The order of the reads. Snapshot pages and balance reads wait in two lines: the first reads of a connection (it shows
// nothing yet), and reads again of what connections already show (after a hole, an overrun or a new registration). First
// reads go first, but of every FIRST_READS_IN_A_ROW + 1 reads one is a read again while any waits, so both lines move
// whatever arrives. A user in the second line whose new connection waits for the same read moves to the first.
//
// Resume. subscribe with resume.eventSeq N. An event can be more than one message (a fill: `order`, then `fill`, both
// with its eventSeq), and the connection can end between them, so N says that a part of event N arrived, not all of it.
// The replay therefore starts with the messages of event N itself that are not a state a later message replaces (its
// `fill`, when the user has one there and asked for fills), byte for byte as they were; then the user's events above N.
// The window holds event N (N, when no fills are asked: every event above it) -> served from it, no core query; the
// window is younger but the core's ring covers it -> one backfill round of the follower into the window (one at a time,
// shared by every waiting client, budgeted); otherwise `resync` RESUME_TOO_OLD and a snapshot. A replay is handed over
// in steps that keep the connection's queue at half its bound, so a long one does not close the connection it serves;
// the connection takes live events once the replay has reached the watermark.
//
// The snapshot of a connection that takes fills, with FILL events folded into it: the fills follow it as frames, so its
// asOf is the event before the first of them (the orders are newer than that, never older). A connection that ends
// among those fills then resumes in front of the ones it did not get.
//
// Slow clients. Each connection has an outbound queue bounded in messages and bytes (`wsQueueMessages`, `wsQueueBytes`,
// counting what is queued here and what the I/O side holds unwritten, whichever path a frame took; the byte test
// leaves out the largest frame since the connection was last empty, so one large snapshot still goes out). An `order` frame replaces a queued `order` frame
// of the same orderId (the latest state wins, it moves to the tail); `fill` frames never coalesce. At the bound the
// connection is closed 4001 RESYNC: nothing is dropped silently, and one client never delays another or this thread.
// The queues grow on demand, and all connections together hold at most `wsQueueTotalBytes` (the frames and
// QUEUED_FRAME_OVERHEAD for each): above it the connection that holds the most is closed 4001, then the next, so slow
// clients pay for the memory they take and a client that reads is not the one that goes.
//
// Engine status. The `engine` frame (EngineStatus.h) is not user data: every connection gets the newest one when it opens
// and every new one after, before and after it subscribes, like `admission`; a queued older one is replaced (key
// ENGINE_FRAME_KEY, never an orderId). `election` frames go to every connection, never coalesced.
//
// Anonymous connections (openAnonymous: a signed-out viewer of the engine status). Such a connection has no user: no
// User entry, no cache, no core query, no order, fill, balance, admission or heartbeat frame. It gets the `engine`
// frames (the newest at open, every new one after) and the `election` frames while it holds the `engine` channel, and
// its outbound queue has a bound of its own (`anonQueueMessages`, `anonQueueBytes`, the same 4001 close at the bound).
// A signed-in connection may name the `engine` channel too; it changes nothing for it (engine frames reach every
// signed-in connection, as before).
//
// Test-only controls (never in a published build; tests/CMakeLists.txt names the failure text each must produce):
// GW_NC_NO_HEARTBEAT, GW_NC_BALANCE_REPLY_LAST, GW_NC_NO_RESNAPSHOT_PACING, GW_NC_UNBOUNDED_QUEUE,
// GW_NC_ROUTE_BY_FRAME_USER, GW_NC_COALESCE_FILLS, GW_NC_FILL_ZERO_TRADE, GW_NC_ANON_USER_BOUND, GW_NC_RESUME_ABOVE_ONLY,
// GW_NC_SNAPSHOT_AS_OF_END, GW_NC_REPLAY_AT_ONCE, GW_NC_NO_TOTAL_BOUND here; GW_NC_NO_REPLAY
// in EventFollower, GW_NC_STITCH_INCLUSIVE and GW_NC_SINGLE_PAGE_ASOF in SnapshotStitch (the stream's controls build
// those sources with the define too, so the stream cases still guard them).

namespace openexchange { namespace gateway { namespace stream {

namespace channel {
inline constexpr unsigned ORDERS = 1u;
inline constexpr unsigned FILLS = 2u;
inline constexpr unsigned BALANCES = 4u;
inline constexpr unsigned ENGINE = 8u; // the engine status frames (the only channel of an anonymous connection)
}

// The coalescing key of the engine frame in a connection's queue (orderIds are positive).
inline constexpr std::int64_t ENGINE_FRAME_KEY = -1;

// What a queued frame costs beside its text (the string and its count, the queue entry, the index of the latest frame
// of an order), as `wsQueueTotalBytes` counts it.
inline constexpr std::int64_t QUEUED_FRAME_OVERHEAD = 160;

namespace close_code {
inline constexpr std::uint16_t CAPACITY = 1013;      // a scoped connection quota was reached
inline constexpr std::uint16_t RESYNC = 4001;        // the outbound queue reached its bound
inline constexpr std::uint16_t PROTOCOL = 4003;      // a client frame named a user (or another protocol error of binding)
}

enum class ResyncReason : std::uint8_t
{
    EVENT_GAP,
    LEADER_CHANGE,
    SESSION_LOST,
    RESUME_TOO_OLD,
};
inline constexpr std::size_t RESYNC_REASONS = 4;
const char *nameOf(ResyncReason reason) noexcept;

using Text = std::shared_ptr<const std::string>;

// The I/O side of one connection, as the duty thread sees it. Every call is non-blocking.
class Outlet
{
public:
    virtual ~Outlet() = default;
    // Hands one frame to the writer; false when its handover is full now (the frame stays queued here).
    virtual bool offer(const Text &frame) = 0;
    virtual std::int64_t unwrittenMessages() const = 0;
    virtual std::int64_t unwrittenBytes() const = 0;
    virtual void close(std::uint16_t code, const char *reason) = 0; // asynchronous
    virtual bool closed() const = 0;                                // the socket is gone
};

// How the stream asks the core: the session's submit (the query budget and the deadline are the session's).
using QueryPort = follow::QueryPort;

struct StreamCoreSettings
{
    std::int64_t eventWindow = 65'536;
    std::int64_t replayPage = 1024;
    std::int64_t gapBufferEvents = 65'536;
    std::int64_t queryBurst = 50;       // queries this core keeps outstanding at most (the session's burst)
    std::int64_t userLingerMs = 30'000;
    std::int64_t headProbeMs = 5000;
    std::int64_t heartbeatMs = 5000;
    std::int64_t wsQueueMessages = 2048;
    std::int64_t wsQueueBytes = 2'097'152;
    std::int64_t wsQueueTotalBytes = 67'108'864; // every connection's queue together
    std::int64_t userMaxConnections = 8; // authenticated connections retained for one user
    std::int64_t anonQueueMessages = 8;   // the outbound bound of an anonymous connection
    std::int64_t anonQueueBytes = 65'536;
    bool balanceStream = true;
};

// What the admin thread reads (metrics). Written by the duty thread with relaxed stores, never a lock. The follower's
// counters (gaps, replayedEvents, replayPages, windowFirstSeq, watermark, eventQueries, backfills, queryFailures) are
// the base; queryFailures also counts the stream's own snapshot and balance reads.
struct StreamStats : follow::EventFollowerStats
{
    std::array<std::atomic<std::uint64_t>, RESYNC_REASONS> resyncs{}; // resync frames sent, by reason
    std::atomic<std::int64_t> usersCached{ 0 };        // users with an order or balance cache
    std::atomic<std::int64_t> users{ 0 };              // users known (connected or lingering)
    std::atomic<std::int64_t> connections{ 0 };        // connections open on the duty side
    std::atomic<std::int64_t> queueHighWater{ 0 };     // the most messages one connection held queued (here + unwritten)
    std::atomic<std::uint64_t> snapshotQueries{ 0 };   // RequestOrderSnapshot pages submitted
    std::atomic<std::uint64_t> balanceQueries{ 0 };    // RequestUserBalances submitted
    std::atomic<std::uint64_t> cacheServes{ 0 };       // snapshots answered from a cache (no core query)
    std::atomic<std::uint64_t> windowResumes{ 0 };     // resumes served from the window
    std::atomic<std::uint64_t> closedAtBound{ 0 };     // connections closed 4001 at their own bound
    std::atomic<std::uint64_t> closedAtTotal{ 0 };     // connections closed 4001 at the bound of all queues together
    std::atomic<std::int64_t> queuedTotalBytes{ 0 };   // what every queue holds now, as wsQueueTotalBytes counts it
    std::atomic<std::uint64_t> userRefusedCapacity{ 0 }; // defense-in-depth OPEN refusals above the per-user cap
    std::atomic<std::uint64_t> staleBalanceLines{ 0 }; // lines discarded while a balance read was in flight
    std::atomic<std::uint64_t> foreignSnapshotRows{ 0 }; // snapshot rows of another user, dropped (a defect upstream)
};

class StreamCore : private follow::EventFollowerListener
{
public:
    using ConfigSource = std::function<std::shared_ptr<const session::CoreConfig>()>;

    // `stats`: where the counters go (the process keeps them for the admin thread); null = this core's own.
    StreamCore(StreamCoreSettings settings, QueryPort &queries, ConfigSource config,
        cluster_tools::runtime::LogRing *log = nullptr, StreamStats *stats = nullptr);
    ~StreamCore() override;
    StreamCore(const StreamCore &) = delete;
    StreamCore &operator=(const StreamCore &) = delete;

    // ---- the core session
    void onRegistered(std::uint64_t sessionEpoch, std::int64_t leadershipTermId, std::int64_t nowNs);
    void onLiveOrderEvent(const wire::OrderEvent &event, std::int64_t nowNs);
    void onLiveBalance(const wire::BalanceUpdate &line, std::int64_t nowNs);
    void onAdmission(const wire::AdmissionState &admission);
    // ---- the engine status feed (EnginePoller, through the duty thread): an `engine` frame goes to every connection
    // and is kept for the connections that open later (a queued older one is replaced); an `election` frame goes to
    // every connection and is not kept
    void onEngineStatus(Text frame);
    void onEngineEvent(const Text &frame);
    // The outcome of a query this core submitted (others are ignored: false).
    bool onOutcome(const session::Outcome &outcome, std::int64_t nowNs);

    // ---- connections (the I/O side through the command ring)
    void open(std::uint64_t connId, std::int64_t userId, std::shared_ptr<Outlet> outlet, std::int64_t nowNs);
    // A connection with no user, subscribed to `engine` only: answered `subscribed` and the newest engine frame.
    void openAnonymous(std::uint64_t connId, std::shared_ptr<Outlet> outlet, std::int64_t nowNs);
    // `frameUserId`: the userId a client frame named (0 = none); only the test-only control GW_NC_ROUTE_BY_FRAME_USER
    // reads it (the I/O side closes such a connection 4003 before it gets here).
    void subscribe(std::uint64_t connId, unsigned channels, std::optional<std::int64_t> resumeFrom, std::int64_t nowNs,
        std::int64_t frameUserId = 0);
    void unsubscribe(std::uint64_t connId, unsigned channels);
    void ping(std::uint64_t connId);
    void gone(std::uint64_t connId, std::int64_t nowNs); // the I/O side says the socket is gone

    // ---- one duty cycle: timers (head probe, heartbeat), the query schedule, closed sockets, linger, the outbound pump
    int doWork(std::int64_t nowNs);

    // ---- views (duty thread)
    bool gapOpen() const noexcept { return m_follower.gapOpen(); }
    std::int64_t lastHeadProbeNs() const noexcept { return m_follower.lastHeadProbeNs(); }
    std::int64_t watermark() const noexcept { return m_follower.watermark(); }
    std::int64_t windowFirstSeq() const noexcept { return m_follower.windowFirstSeq(); }
    std::size_t windowSize() const noexcept { return m_follower.windowSize(); }
    std::size_t connectionCount() const noexcept { return m_conns.size(); }
    std::size_t queuedWork() const noexcept { return m_firstReads.size() + m_readsAgain.size(); }
    std::size_t outstandingQueries() const noexcept { return m_outstanding.size() + m_follower.outstandingQueries(); }
    const StreamStats &stats() const noexcept { return m_stats; }
    bool userCached(std::int64_t userId) const;

private:
    using OrderRow = follow::StitchRow;

    struct Pending
    {
        Text text;
        std::int64_t key = 0; // != 0: coalesces with a queued frame of the same key (an order frame: its orderId)
        bool dead = false;
    };

    struct Conn
    {
        std::uint64_t id = 0;
        std::int64_t userId = 0;     // 0 on an anonymous connection (no User entry)
        bool anonymous = false;
        std::uint64_t openOrder = 0; // arrival order (oldest first for re-snapshots)
        std::shared_ptr<Outlet> out;
        unsigned subscribed = 0;
        bool ordersActive = false;
        bool fillsActive = false;
        bool balancesActive = false;
        bool ordersPending = false;   // waits for an order snapshot
        bool ordersAgain = false;     // it showed orders before the resync it now waits after
        bool fillsWithOrders = false; // fills start with the order snapshot (the folded fills first)
        bool balancesPending = false;
        bool resumePending = false;
        std::int64_t resumeFrom = -1; // the replay goes on above this event
        bool resumeRepeats = false;   // and first sends the fill of that event again (until it was served once)
        unsigned resumeChannels = 0;  // ORDERS and FILLS asked with the resume
        bool closing = false;
        bool dirty = false;           // in m_dirty
        std::deque<Pending> queue;
        std::uint64_t queueBase = 0;                          // absolute index of queue.front()
        std::unordered_map<std::int64_t, std::uint64_t> orderFrameAt; // orderId -> absolute index of its queued frame
        std::int64_t queuedMessages = 0;
        std::int64_t queuedBytes = 0;
        std::int64_t largestFrameBytes = 0; // the largest frame since the connection was last empty (the byte test)
        std::int64_t heldBytes = 0;         // this connection's part of m_heldBytes
    };

    enum class Cache : std::uint8_t
    {
        NONE,
        STITCHING, // order pages in flight or waiting for the gap to close
        READY,
    };
    enum class Bal : std::uint8_t
    {
        NONE,
        LOADING,
        READY,
    };

    // The read of one kind a user has waiting for the scheduler.
    struct Waiting
    {
        std::uint64_t workId = 0; // 0 = none waits (an entry of the lines with another id is void)
        bool first = false;       // which line it is in
    };

    struct User
    {
        std::int64_t id = 0;
        std::vector<std::uint64_t> conns;
        std::int64_t lingerUntilNs = -1; // no connection: dropped after this
        Cache orders = Cache::NONE;
        std::map<std::int64_t, OrderRow> open; // READY: the open orders as of `asOfSeq`
        std::uint64_t stitchGen = 0;
        Waiting pageRead;
        follow::SnapshotStitch stitch; // STITCHING: the pages read so far
        Bal bal = Bal::NONE;
        std::uint64_t balGen = 0;
        Waiting balanceRead;
        std::map<std::int32_t, std::pair<std::int64_t, std::int64_t>> balances; // assetId -> available, locked
        std::optional<session::BalancesReply> heldReply; // GW_NC_BALANCE_REPLY_LAST only
    };

    enum class WorkKind : std::uint8_t
    {
        SNAPSHOT_PAGE,
        BALANCES,
    };
    struct Work
    {
        WorkKind kind = WorkKind::SNAPSHOT_PAGE;
        std::int64_t userId = 0;
        std::uint64_t gen = 0;
        std::uint64_t id = 0; // unique per entry
    };

    // ---- events (the follower's listener)
    void onInOrder(const wire::OrderEvent &event) override; // routes it
    void onCaughtUp() override;                             // finishes the stitches that waited for the window
    void onOverrun(follow::GapReason reason) override;      // resyncs every connection, re-reads the order caches
    void onHole() override;                                 // re-reads the balances
    void route(const wire::OrderEvent &event);

    // ---- users and caches
    User &userOf(std::int64_t userId);
    void dropUser(std::int64_t userId);
    void startStitch(User &u);
    void onSnapshotPage(User &u, const session::SnapshotReply &reply);
    void finishStitch(User &u);
    void serveOrdersFromCache(User &u, Conn &c);
    bool wantsBalances(const User &u); // one of its connections is subscribed to them
    void startBalances(User &u);
    void onBalancesReply(User &u, const session::BalancesReply &reply);
    void sendBalanceSnapshot(User &u, Conn &c);

    // ---- connections
    Conn *conn(std::uint64_t connId);
    void ensureSnapshots(Conn &c, User &u);
    void processResume(Conn &c, std::int64_t nowNs);
    void sendResync(Conn &c, ResyncReason reason);
    void replayFromWindow(Conn &c, bool orders, bool fills);
    void account(Conn &c); // brings the connection's part of m_heldBytes up to date
    void holdTotalBound();
    void enqueue(Conn &c, Text text, std::int64_t key = 0);
    void closeConn(Conn &c, std::uint16_t code, const char *reason);
    void removeConn(std::uint64_t connId, std::int64_t nowNs);
    int pump();

    // ---- queries
    // A connection of the user waits for this read and shows nothing of its kind yet.
    bool firstRead(const User &u, WorkKind kind);
    void queueRead(User &u, WorkKind kind, bool front = false);
    // A read again that a new connection now waits for too goes to the line of the first reads.
    void promoteRead(User &u, WorkKind kind);
    int schedule(std::int64_t nowNs);
    void retryLater(const Work &w);

    // ---- frames
    Text orderFrame(const wire::OrderEvent &e) const;
    Text fillFrame(const wire::OrderEvent &e) const;
    std::string assetCode(std::int32_t assetId) const;

    template<typename... Args>
    void logLine(cluster_tools::runtime::LogLevel level, std::int64_t nowNs, const char *format, Args... args)
    {
        if (nullptr != m_log)
        {
            m_log->push(level, nowNs, format, args...);
        }
    }

    StreamCoreSettings m_settings;
    QueryPort &m_queries;
    ConfigSource m_config;
    cluster_tools::runtime::LogRing *m_log;
    StreamStats m_ownStats;
    StreamStats &m_stats;

    // the event window, gaps, replay, overrun, backfill and the head probe
    follow::EventFollower m_follower;

    Text m_engineStatus; // the newest engine frame (sent on open)

    // timers
    std::int64_t m_lastHeartbeatNs = -1;
    std::int64_t m_lastSweepNs = -1;

    // users and connections
    std::unordered_map<std::int64_t, User> m_users;
    std::unordered_map<std::uint64_t, Conn> m_conns;
    std::uint64_t m_nextOpenOrder = 0;
    std::int64_t m_heldBytes = 0;       // what the queues hold together; a writer's progress is seen at account()
    std::vector<std::uint64_t> m_dirty; // connections with queued frames to hand over
    std::vector<std::uint64_t> m_toRemove;

    // queries
    static constexpr int FIRST_READS_IN_A_ROW = 3; // while a read again waits
    std::deque<Work> m_firstReads;
    std::deque<Work> m_readsAgain;
    int m_firstInARow = 0;
    std::uint64_t m_workId = 0;
    std::unordered_map<std::uint64_t, Work> m_outstanding; // ticket -> what it asked (the follower keeps its own)
    std::uint64_t m_generation = 0; // stitch and balance generations: one counter, so a re-created user never reuses one
    std::int64_t m_outstandingUserWork = 0;                 // snapshot pages and balance reads outstanding
};

}}}

#endif
