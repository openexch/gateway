#ifndef GATEWAY_PROJECTOR_APP_H
#define GATEWAY_PROJECTOR_APP_H

#include <atomic>
#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <vector>

#include "gateway/common/PgConn.h"
#include "gateway/common/ProcessShell.h"

#include "JournalHeads.h"
#include "ProjectionStore.h"

// oe-projector - the history projector: one process per copy, N copies on N hosts, one writer among them by a lease in
// the projection database. It follows the core's order journal over the network (Aeron Archive control and replay
// from a list of member archives) and writes the history relations oe-gateway reads. It decides nothing about money:
// a projector that is down, slow or wrong makes history stale, never money wrong.
//
// Threads: main (the supervisor), pj-duty (Aeron: the journal sources and the cluster session, FollowDuty.h; never waits
// for PostgreSQL), pj-pg (the only thread that talks to PostgreSQL: the schema, the lease, the fenced write transactions,
// HistoryWork.h), pj-node (the member nodes' /health and /metrics, while this copy is the writer), pj-admin (/health,
// /ready, /metrics on HISTORY_PROJECTOR_ADMIN_BIND). A standby holds no replay and no cluster session: pj-duty attaches
// only while pj-pg holds the lease (ProjectorShared::writer). pj-duty and pj-pg exchange the records and what each
// transaction committed through FollowExchange.h.
//
// Commands:
//   oe-projector            the service
//   oe-projector --rebuild  waits for the writer lease, then in one transaction resets the state row and truncates every
//                           base table (ProjectionStore.h), releases the lease and exits 0; the service copies then
//                           project again from the first record. 75 when stopped or when the commit failed (run it
//                           again: it is idempotent), 78 on a configuration or schema problem. A history that is not
//                           empty is rebuilt only while the journals still hold all of it: 65 when they begin above what
//                           the history has (nothing changed), 75 when a source did not answer.
//   oe-projector --journal-heads
//                           prints what the sources' journals still hold as one line of JSON (JournalHeads.h headsJson)
//                           and exits 0; needs no database; 75 when a source did not answer or cannot be read.
//   oe-projector --begin-at N --reason TEXT
//                           starts an empty history at record N because the journals no longer hold the records before
//                           it (ProjectionStore.h). N is the firstSeq --journal-heads prints, checked again here. Waits
//                           for the writer lease; 0 done, 65 refused (nothing changed), 75 as above.
// Exit codes: ExitCodes.h; 64 for an unknown or incomplete argument; 65 for a command the journals or the history refuse.

namespace openexchange { namespace gateway {

// What pj-pg and pj-duty share. Nothing else crosses between them.
struct ProjectorShared
{
    std::atomic<bool> writer{ false };       // pj-pg holds the lease: pj-duty may hold replays and the session (writerNow)
    std::atomic<int> fatalExit{ 0 };         // nonzero: pj-pg asks the process to stop with this code
    std::atomic<std::int64_t> replaysOpen{ 0 }; // replays this copy holds (pj-duty)
    std::atomic<bool> sessionOpen{ false };  // the head-probe session is open (pj-duty)
    std::atomic<std::int64_t> writerUntilNs{ 0 }; // monotonic ns: the step-down point of pj-pg's last confirmation
    std::atomic<std::int64_t> lastBeatNs{ -1 };    // monotonic ns the last beat this copy committed stands for (its
                                                   // probe's send time); -1: none
    std::atomic<std::uint64_t> beats{ 0 };         // beats this copy committed
};

// True while pj-pg holds the lease and `nowNs` (monotonic) is before the step-down point of its last confirmation.
// pj-duty holds replays and the session only while this is true, whether or not pj-pg is blocked in a statement.
bool writerNow(const ProjectorShared &shared, std::int64_t nowNs);
// The step-down point after a confirmation: the lease less one renewal interval (a third of it). A confirmation is
// the time its statement was sent, no later than the database's clock at the fence, so the copy stops acting as the
// writer one renewal interval before the database can hand the lease to another copy.
std::int64_t writerHoldNs(std::int64_t leaseMs);

// The writer's batches: the seam the follow-and-apply logic plugs into. Called on pj-pg only.
class FencedWork
{
public:
    virtual ~FencedWork() = default;
    // The lease was taken, or reasserted after a lost connection: `state` is the row as the database holds it now,
    // the only cursor there is.
    virtual void onWriter(const projector::ProjectionState &state) = 0;
    virtual void onStandby() = 0;
    // A batch is ready to commit now.
    virtual bool due(std::int64_t nowNs) = 0;
    // Nothing was due: waits up to `ms` for work to arrive (or for wake, called from another thread at the stop).
    virtual void waitForWork(std::int64_t ms) = 0;
    virtual void wake() = 0;
    // The batch's rows, inside the fenced transaction; `advance` is what the state row moves to with them.
    virtual bool write(PgConn &conn, const std::string &token, projector::StateAdvance &advance, std::string &error) = 0;
    virtual void committed(const projector::StateAdvance &advance) = 0;
};

// Test builds only (never set by the production binary).
struct ProjectorHooks
{
    ProcessHooks process;
    std::function<std::unique_ptr<FencedWork>()> makeWork; // empty: the shipped batches (HistoryWork.h)
    std::function<void()> beforeFence;                     // runs inside each batch, between its writes and the fence
    std::function<void()> beforeCommit;                    // runs inside each batch, between the fence and the COMMIT
    std::function<projector::JournalHeads(const ProjectorSettings &)> readHeads; // empty: readJournalHeads
};

inline constexpr int EXIT_USAGE = 64;
inline constexpr int EXIT_REFUSED = 65;

// The command line.
struct ProjectorCommand
{
    enum class Kind : std::uint8_t
    {
        SERVE,
        REBUILD,
        JOURNAL_HEADS,
        BEGIN
    };
    Kind kind = Kind::SERVE;
    std::int64_t beginAt = 0;
    std::string reason;
};
// False with `error` (exit 64).
bool parseCommand(const std::vector<std::string> &args, ProjectorCommand &out, std::string &error);

// Why a history in `state` may not be emptied and projected again from journals that begin at `beginning`; "" when it may.
// `genesisId` is the journals'.
std::string rebuildRefusal(const projector::ProjectionState &state, const projector::Beginning &beginning,
    std::int64_t genesisId);

int projectorMain(int argc, char **argv, const ProjectorHooks &hooks);

}}

#endif
