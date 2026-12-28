#ifndef GATEWAY_COMMON_EVENT_FOLLOWER_H
#define GATEWAY_COMMON_EVENT_FOLLOWER_H

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <map>
#include <unordered_map>
#include <vector>

#include "cluster_tools/runtime/LogRing.h"

#include "gateway/common/SessionParts.h"
#include "gateway/common/Wire.h"

// EventFollower - the exchange-wide order event stream as one consumer on a core session sees it: every OrderEvent
// exactly once, in eventSeq order, with no hole, or an explicit overrun. Owned by one thread (the duty thread of its
// process) and touched by no other. Pure: no Aeron, no socket, no clock of its own; every call takes the time it runs
// at. The session feeds it (onRegistered, onLiveOrderEvent, onOutcome), it asks the core through a QueryPort, and it
// tells its owner what happened through an EventFollowerListener. Nothing here blocks.
//
// The event window. The last `eventWindow` order events in eventSeq order and the watermark W: every event up to W was
// received (live or replayed) and handed to the owner. Derived state, empty at start: the first head probe
// (RequestOrderEvents with maxEvents 0) sets W to the core's last eventSeq. Live events that arrive before it are kept
// (at most `gapBufferEvents`) and sorted out when W is known.
//
// Gaps. eventSeq is dense. A live event above W + 1, a new registration (session lost or leader changed: broadcast
// frames may be gone) or a head probe that reports lastSeq above W opens a gap: the follower asks RequestOrderEvents
// from W in pages of `replayPage` and buffers live events meanwhile (at most `gapBufferEvents`). A gap closes once a
// reply has named the core's head and every event up to it was handed over: a gap that fills is only delay.
//
// Lost frames (onHole). Live frames and replies share one egress queue in apply order, so an eventSeq that appears
// (a live event, or the head a reply names) with others missing below it proves that frames were lost before it. The
// owner is told at each such discovery, also of a further loss while a gap is already open: the events come back by
// replay, whatever else was lost with them (a balance line has no sequence) does not. It is told once more when the
// first eventSeq becomes known: a loss before it could not show.
// Not noticed: a loss with no order event in it. A balance line lost alone (a deposit or a withdrawal has no order
// event, and a line can be lost while the event beside it arrives) skips no eventSeq, so nothing here can tell.
//
// Overrun. The core's ring starts above W + 1, the core is behind the cursor, or the buffer bound is reached: the
// window is cleared, W moves to the newest event known, and the owner is told (onOverrun) before any buffered event
// above the new W is handed over. The events in the hole are gone for this follower; what that means for its clients
// is the owner's decision.
//
// Backfill. The owner may ask for older events than the window holds (a client resuming from an eventSeq): one round
// at a time reads them from the core's ring and puts them in front of the window, if the window's front did not move
// meanwhile and they fit; otherwise the round ends with nothing added and the owner judges again.
//
// The head probe. Every `headProbeMs` after the first registration, one RequestOrderEvents with maxEvents 0: a real
// round trip through the log (the readiness signal), and the check that W has not fallen behind the core's head.
//
// Test-only control (never in a published build; tests/CMakeLists.txt names the failure text it must produce):
// GW_NC_NO_REPLAY (a hole is skipped, never replayed).

namespace openexchange { namespace gateway { namespace follow {

// How a consumer asks the core: the session's submit (the query budget and the deadline are the session's).
class QueryPort
{
public:
    virtual ~QueryPort() = default;
    virtual session::SubmitResult submit(session::Command command) = 0;
};

// Why a gap opened. A gap that becomes an overrun keeps its reason (a seam names the gap it widened).
enum class GapReason : std::uint8_t
{
    EVENT_GAP,     // a hole in the live stream, or the head probe ahead of the watermark
    LEADER_CHANGE, // registered again on the same session (a new leader)
    SESSION_LOST,  // registered on a new session
};
const char *nameOf(GapReason reason) noexcept;

struct EventFollowerSettings
{
    std::int64_t eventWindow = 65'536;
    std::int64_t replayPage = 1024;
    std::int64_t gapBufferEvents = 65'536;
    std::int64_t headProbeMs = 5000;
    const char *logName = "follower";                         // the first word of each log line
    const char *overrunConsequence = "the owner starts over"; // what the owner does at an overrun (its log line)
};

// What an admin thread reads (metrics). Written by the owning thread with relaxed stores, never a lock.
struct EventFollowerStats
{
    std::atomic<std::uint64_t> gaps{ 0 };           // gaps opened
    std::atomic<std::uint64_t> replayedEvents{ 0 }; // events taken from a replay or backfill page
    std::atomic<std::uint64_t> replayPages{ 0 };
    std::atomic<std::int64_t> windowFirstSeq{ 0 };
    std::atomic<std::int64_t> watermark{ -1 };
    std::atomic<std::uint64_t> eventQueries{ 0 };   // RequestOrderEvents submitted (replay, backfill, head probe)
    std::atomic<std::uint64_t> backfills{ 0 };      // backfill rounds completed
    std::atomic<std::uint64_t> queryFailures{ 0 };  // queries that ended without a reply (retried)
};

// The owner's side. Every call comes from inside an EventFollower call, on the owning thread.
class EventFollowerListener
{
public:
    virtual ~EventFollowerListener() = default;
    // The next event in eventSeq order (watermark() is its eventSeq; the window holds it unless eventWindow is 0).
    // Once per eventSeq. The reference is valid for the call only.
    virtual void onInOrder(const wire::OrderEvent &event) = 0;
    // The window now holds every event up to the watermark with no gap open: a gap closed, or the first head probe
    // set the watermark with nothing missing.
    virtual void onCaughtUp() = 0;
    // An overrun: the window is empty and the watermark moved past a hole. Called before any buffered event above the
    // new watermark is handed over (those follow through onInOrder).
    virtual void onOverrun(GapReason reason) = 0;
    // Order events of the session were lost before this moment, or may have been (the first eventSeq known); the events
    // are replayed. A query submitted from now on is answered with everything the lost frames carried. A loss without an
    // order event in it makes no call.
    virtual void onHole() {}
};

class EventFollower
{
public:
    // `stats`: where the counters go (the owner may keep them for an admin thread); null = this follower's own.
    EventFollower(EventFollowerSettings settings, QueryPort &queries, EventFollowerListener &listener,
        cluster_tools::runtime::LogRing *log = nullptr, EventFollowerStats *stats = nullptr);
    EventFollower(const EventFollower &) = delete;
    EventFollower &operator=(const EventFollower &) = delete;

    // ---- the core session
    struct Registration
    {
        bool first = true;                         // the first registration of this follower: nothing to recover
        GapReason reason = GapReason::EVENT_GAP;   // otherwise: LEADER_CHANGE or SESSION_LOST
    };
    // A registration (AdminAck at the exact version). The first one only arms the head probe; a later one opens a gap
    // from the watermark (when it is known) and says why.
    Registration onRegistered(std::uint64_t sessionEpoch, std::int64_t leadershipTermId);
    void onLiveOrderEvent(const wire::OrderEvent &event, std::int64_t nowNs);
    // The outcome of a query this follower submitted (true); any other ticket is not its own (false).
    bool onOutcome(const session::Outcome &outcome, std::int64_t nowNs);

    // ---- one duty cycle: the next replay page of an open gap, the next backfill page, the head probe when due
    int doWork(std::int64_t nowNs);
    // Stores the watermark and the window's first eventSeq into the stats (the owner calls it once per cycle).
    void publishStats() noexcept;

    // ---- backfill: events older than the window
    bool backfillRunning() const noexcept { return m_backfill.running; }
    std::int64_t backfillFrom() const noexcept { return m_backfill.from; }
    // Starts a round that reads every event above `afterSeq` up to the window's first eventSeq - 1. Ignored while a
    // round runs.
    void startBackfill(std::int64_t afterSeq);

    // ---- views (owning thread)
    bool gapOpen() const noexcept { return m_watermark < 0 || m_gap.open; } // no watermark yet counts as a gap
    std::int64_t watermark() const noexcept { return m_watermark; }
    std::int64_t windowFirstSeq() const noexcept;
    const std::deque<wire::OrderEvent> &window() const noexcept { return m_window; }
    std::size_t windowSize() const noexcept { return m_window.size(); }
    // The highest logPosition of an event the window no longer holds (or never held): a span of the log that reaches
    // it cannot be rebuilt from the window.
    std::int64_t evictedMaxPosition() const noexcept { return m_evictedMaxPosition; }
    std::int64_t coreLastSeq() const noexcept { return m_coreLastSeq; }             // -1 before the first reply
    std::int64_t coreFirstAvailable() const noexcept { return m_coreFirstAvailable; } // -1 before the first reply
    std::int64_t lastHeadProbeNs() const noexcept { return m_lastProbeAnswerNs; }
    std::size_t outstandingQueries() const noexcept { return m_outstanding.size(); }
    const EventFollowerSettings &settings() const noexcept { return m_settings; }
    const EventFollowerStats &stats() const noexcept { return m_stats; }

private:
    enum class Kind : std::uint8_t
    {
        REPLAY,
        BACKFILL,
        PROBE,
    };

    void sawSeq(std::int64_t eventSeq, bool live);
    void acceptInOrder(const wire::OrderEvent &event);
    void append(const wire::OrderEvent &event);
    void openGap(GapReason reason);
    void drainBuffer();
    void closeGapIfDone();
    void overrun(std::int64_t newWatermark, GapReason reason);
    void onEventsReply(const session::EventsReply &reply, std::int64_t nowNs);
    void onProbeReply(const session::EventsReply &reply, std::int64_t nowNs);
    void onBackfillReply(const session::EventsReply &reply);
    void retryLater(Kind kind);
    void submit(Kind kind, session::Command command);

    template<typename... Args>
    void logLine(cluster_tools::runtime::LogLevel level, std::int64_t nowNs, const char *format, Args... args)
    {
        if (nullptr != m_log)
        {
            m_log->push(level, nowNs, format, args...);
        }
    }

    EventFollowerSettings m_settings;
    QueryPort &m_queries;
    EventFollowerListener &m_listener;
    cluster_tools::runtime::LogRing *m_log;
    EventFollowerStats m_ownStats;
    EventFollowerStats &m_stats;

    // the window
    std::deque<wire::OrderEvent> m_window;
    std::int64_t m_watermark = -1;          // W; -1 = not known yet (no head probe answered)
    std::int64_t m_seenSeq = -1;            // the highest eventSeq seen live or named by a reply (onHole)
    std::int64_t m_evictedMaxPosition = -1;
    std::int64_t m_coreLastSeq = -1;        // the core's lastSeq in its latest OrderEventsEnd
    std::int64_t m_coreFirstAvailable = -1;

    struct Gap
    {
        bool open = false;
        GapReason reason = GapReason::EVENT_GAP;
        bool inFlight = false;
        std::map<std::int64_t, wire::OrderEvent> buffer; // live events above W while the gap is open
        std::int64_t targetSeq = -1;                     // the core's lastSeq at the latest reply
    } m_gap;
    std::vector<wire::OrderEvent> m_initBuffer; // live events before the first head probe answered

    struct Backfill
    {
        bool running = false;
        std::int64_t from = 0;      // exclusive: the oldest resume being served
        std::int64_t to = 0;        // inclusive: the window's first seq - 1 at the start
        std::int64_t frontSeq = 0;  // the window's first seq at the start (must not move)
        std::int64_t cursor = 0;
        bool inFlight = false;
        std::vector<wire::OrderEvent> events;
    } m_backfill;

    // sessions
    bool m_registeredOnce = false;
    std::uint64_t m_epoch = 0;
    std::int64_t m_term = -1;

    // the head probe
    std::int64_t m_lastProbeSentNs = -1;
    bool m_probeInFlight = false;
    std::int64_t m_lastProbeAnswerNs = -1;

    std::unordered_map<std::uint64_t, Kind> m_outstanding; // ticket -> what it asked
};

}}}

#endif
