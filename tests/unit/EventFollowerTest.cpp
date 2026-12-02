// T0 rows of the order event follower (EventFollower) and the snapshot stitch (SnapshotStitch) on their own, against
// the model core of CoreModel.h, with a minimal owner in place of a process: every event exactly once and in order
// across a hole, a leader change and a new session; the first head probe; the overrun; the backfill; the fold of
// paged snapshots with the window, its wait for a gap and its restart. The stream's rows (StreamCoreTest.cpp) cover the
// same rules through StreamCore. Each control of tests/CMakeLists.txt rebuilds these sources with one rule off and runs
// the case that guards it.

#include <algorithm>
#include <map>
#include <set>
#include <string>
#include <variant>
#include <vector>

#include "Check.h"
#include "CoreModel.h"
#include "gateway/common/EventFollower.h"
#include "gateway/common/SnapshotStitch.h"

using namespace gwtest::core_model;

namespace {

constexpr std::int64_t MS = 1'000'000LL;

class Owner : public follow::EventFollowerListener
{
public:
    void onInOrder(const wire::OrderEvent &event) override
    {
        if (nullptr != follower && follower->watermark() != event.eventSeq)
        {
            CHECK_MSG(false, "event " + std::to_string(event.eventSeq) + " handed over at watermark " +
                std::to_string(follower->watermark()));
        }
        seqs.push_back(event.eventSeq);
    }
    void onCaughtUp() override { caughtUp++; }
    void onOverrun(follow::GapReason reason) override
    {
        overruns.push_back(reason);
        windowAtOverrun = nullptr == follower ? 0 : follower->windowSize();
    }

    const follow::EventFollower *follower = nullptr;
    std::vector<std::int64_t> seqs;
    std::vector<follow::GapReason> overruns;
    std::size_t windowAtOverrun = 0;
    int caughtUp = 0;
};

follow::EventFollowerSettings followerSettings()
{
    follow::EventFollowerSettings s;
    s.headProbeMs = 1'000'000; // only the first probe unless a test says otherwise
    s.logName = "test";
    return s;
}

// The owner's side of one process: the follower, one user's stitch, and the egress of the model core.
class FollowRig
{
public:
    explicit FollowRig(follow::EventFollowerSettings s = followerSettings()) : follower(s, fake, owner)
    {
        owner.follower = &follower;
    }

    // the first registration and the first head probe: the watermark is the core's head
    void start()
    {
        CHECK(follower.onRegistered(1, 1).first);
        step(3);
    }

    // one duty cycle: the core answers what was asked (unless holding), the egress arrives
    void step(int n = 1)
    {
        for (int i = 0; i < n; ++i)
        {
            now += MS;
            follower.doWork(now);
            if (autoAnswer)
            {
                fake.answerAll();
            }
            fake.deliver(*this, now);
            follower.doWork(now);
        }
    }

    // ---- what FakeCore::deliver calls
    void onLiveOrderEvent(const wire::OrderEvent &event, std::int64_t nowNs) { follower.onLiveOrderEvent(event, nowNs); }
    void onLiveBalance(const wire::BalanceUpdate &, std::int64_t) {}
    void onOutcome(const gs::Outcome &o, std::int64_t nowNs)
    {
        if (follower.onOutcome(o, nowNs))
        {
            return;
        }
        const auto it = pageTickets.find(o.ticket);
        if (it == pageTickets.end())
        {
            CHECK_MSG(false, "an outcome of no query: ticket " + std::to_string(o.ticket));
            return;
        }
        pageTickets.erase(it);
        const auto *page = std::get_if<gs::SnapshotReply>(&o.reply);
        CHECK(nullptr != page);
        std::uint64_t foreign = 0;
        if (nullptr != page && !stitch.addPage(*page, stitchUser, foreign))
        {
            askPage();
        }
    }

    // ---- the stitch of one user
    void startStitch(std::int64_t userId)
    {
        stitchUser = userId;
        stitch.reset();
        askPage();
    }
    void askPage()
    {
        wire::RequestOrderSnapshot q;
        q.userId = stitchUser;
        q.fromOrderId = stitch.nextOrderId();
        const gs::SubmitResult r = fake.submit(gs::Command{ q });
        pageTickets.insert(r.ticket);
    }

    FakeCore fake;
    Owner owner;
    follow::EventFollower follower;
    follow::SnapshotStitch stitch;
    std::int64_t stitchUser = 0;
    std::set<std::uint64_t> pageTickets;
    std::int64_t now = 1'000'000'000;
    bool autoAnswer = true;
};

// every eventSeq in from..to handed over once, in order, and nothing else
void expectEveryEvent(const Owner &o, std::int64_t from, std::int64_t to)
{
    std::int64_t previous = from - 1;
    std::set<std::int64_t> seen;
    for (const std::int64_t s : o.seqs)
    {
        if (s <= previous)
        {
            CHECK_MSG(false, "event " + std::to_string(s) + " handed over twice or out of order");
        }
        previous = std::max(previous, s);
        seen.insert(s);
    }
    for (std::int64_t s = from; s <= to; ++s)
    {
        if (0 == seen.count(s))
        {
            CHECK_MSG(false, "event " + std::to_string(s) + " missing");
        }
    }
    CHECK_MSG(seen.size() == static_cast<std::size_t>(to - from + 1),
        "events outside " + std::to_string(from) + ".." + std::to_string(to) + " handed over");
}

// the stitched rows with the following events applied are the core's open orders of the user, filled quantities equal
void expectStitchedState(const follow::SnapshotStitch::Result &r, const FakeCore &core, std::int64_t userId)
{
    follow::StitchRows rows = r.rows;
    for (const wire::OrderEvent *e : r.following)
    {
        if (e->eventSeq <= r.asOfSeq)
        {
            CHECK_MSG(false, "following event " + std::to_string(e->eventSeq) + " at or below asOf " +
                std::to_string(r.asOfSeq));
        }
        follow::applyEvent(rows, *e);
    }
    std::map<std::int64_t, std::int64_t> expect;
    for (const auto &[id, e] : core.open)
    {
        if (e.userId == userId)
        {
            expect[id] = e.filledQty;
        }
    }
    std::map<std::int64_t, std::int64_t> got;
    for (const auto &[id, row] : rows)
    {
        got[id] = std::visit([](const auto &v) { return v.filledQty; }, row.v);
    }
    CHECK_MSG(expect == got, "stitched state differs from the core: core has " + std::to_string(expect.size()) +
        " open, stitch " + std::to_string(got.size()));
}

}

// A hole in the live stream is asked from the core and filled: every event once, in order; the gap closes.
TEST(follow_gap_is_replayed)
{
    FollowRig rig;
    rig.start();
    CHECK(0 == rig.follower.watermark() && 1 == rig.owner.caughtUp);
    const std::int64_t a = rig.fake.create(1);
    rig.fake.create(2);
    rig.fake.create(1);
    rig.step(2);
    rig.fake.dropLive = true; // two events never arrive live
    rig.fake.fill(a, SCALE);
    rig.fake.create(2);
    rig.fake.dropLive = false;
    rig.fake.fill(a, SCALE); // the next live event shows the hole
    rig.step(5);
    CHECK_MSG(rig.fake.replayQueries >= 1, "the hole was asked from the core");
    expectEveryEvent(rig.owner, 1, rig.fake.seq);
    CHECK(!rig.follower.gapOpen());
    CHECK(rig.owner.overruns.empty());
    CHECK(1 == rig.follower.stats().gaps.load());
    CHECK(rig.fake.seq == rig.follower.watermark() && 6 == rig.follower.windowSize());
}

// A later registration opens a gap from the watermark even when no live event shows a hole: same session is a leader
// change, a new session is SESSION_LOST; the broadcasts in between are replayed.
TEST(follow_registration_replays)
{
    FollowRig rig;
    rig.start();
    rig.fake.create(1);
    rig.step(2);
    rig.fake.dropLive = true;
    rig.fake.create(1);
    rig.fake.create(3);
    rig.fake.dropLive = false;
    const follow::EventFollower::Registration leader = rig.follower.onRegistered(1, 2);
    CHECK(!leader.first && follow::GapReason::LEADER_CHANGE == leader.reason);
    CHECK(rig.follower.gapOpen());
    rig.step(4);
    expectEveryEvent(rig.owner, 1, 3);
    CHECK(!rig.follower.gapOpen());
    rig.fake.dropLive = true;
    rig.fake.create(1);
    rig.fake.dropLive = false;
    const follow::EventFollower::Registration lost = rig.follower.onRegistered(2, 2);
    CHECK(!lost.first && follow::GapReason::SESSION_LOST == lost.reason);
    rig.step(4);
    expectEveryEvent(rig.owner, 1, 4);
    CHECK(2 == rig.follower.stats().gaps.load());
    CHECK(rig.owner.overruns.empty());
}

// Live events before the first head probe answers are kept and sorted out by the watermark: those at or below it are
// not handed over (the owner reads state from the core) and mark the log position the window never held.
TEST(follow_first_probe_sets_watermark)
{
    FollowRig rig;
    rig.fake.create(1);
    rig.fake.create(1);
    const std::int64_t secondPosition = rig.fake.position;
    rig.follower.onRegistered(1, 1);
    rig.step(1); // the probe is answered after the two live events in the egress
    CHECK(2 == rig.follower.watermark());
    CHECK(rig.owner.seqs.empty() && 1 == rig.owner.caughtUp && !rig.follower.gapOpen());
    CHECK(secondPosition == rig.follower.evictedMaxPosition());
    rig.fake.create(1);
    rig.step(2);
    expectEveryEvent(rig.owner, 3, 3);
}

// The core's ring no longer holds the hole: an explicit overrun, the window cleared before the owner hears of it, the
// watermark at the core's head, and the stream goes on above it.
TEST(follow_overrun_is_explicit)
{
    FollowRig rig;
    rig.start();
    rig.fake.create(1);
    rig.step(2);
    rig.fake.ringCapacity = 4;
    rig.fake.dropLive = true;
    for (int i = 0; i < 10; ++i)
    {
        rig.fake.create(2);
    }
    rig.fake.dropLive = false;
    rig.fake.create(1);
    rig.step(4);
    CHECK_MSG(1 == rig.owner.overruns.size() && follow::GapReason::EVENT_GAP == rig.owner.overruns[0],
        "one overrun, EVENT_GAP: " + std::to_string(rig.owner.overruns.size()));
    CHECK_MSG(0 == rig.owner.windowAtOverrun, "the window is cleared before the owner hears of the overrun");
    CHECK(rig.fake.seq == rig.follower.watermark() && !rig.follower.gapOpen());
    rig.fake.create(1);
    rig.step(2);
    CHECK(rig.fake.seq == rig.owner.seqs.back() && rig.fake.seq == rig.follower.watermark());
    // the owner heard each event at most once and never one of the hole
    std::set<std::int64_t> once(rig.owner.seqs.begin(), rig.owner.seqs.end());
    CHECK(once.size() == rig.owner.seqs.size());
    for (std::int64_t s = 2; s <= 12; ++s)
    {
        CHECK_MSG(0 == once.count(s), "event " + std::to_string(s) + " of the hole handed over");
    }
}

// A backfill round puts older events from the core's ring in front of the window, without handing them over again.
TEST(follow_backfill_prepends)
{
    FollowRig rig;
    for (int i = 0; i < 5; ++i)
    {
        rig.fake.create(1);
    }
    rig.start(); // watermark 5, the window empty
    rig.fake.create(1);
    rig.fake.create(1);
    rig.step(2);
    CHECK(6 == rig.follower.windowFirstSeq() && 2 == rig.follower.windowSize());
    rig.follower.startBackfill(2);
    CHECK(rig.follower.backfillRunning() && 2 == rig.follower.backfillFrom());
    rig.step(3);
    CHECK(!rig.follower.backfillRunning());
    CHECK_MSG(3 == rig.follower.windowFirstSeq() && 5 == rig.follower.windowSize(),
        "window from " + std::to_string(rig.follower.windowFirstSeq()));
    CHECK(1 == rig.follower.stats().backfills.load());
    expectEveryEvent(rig.owner, 6, 7);
}

// The stitch across pages: orders created, filled and cancelled between the pages fold into the result; the result
// with the events that follow it is the core's state; nothing that follows is at or below asOf.
TEST(follow_stitch_across_pages)
{
    FollowRig rig;
    rig.start();
    const std::int64_t user = 7;
    std::vector<std::int64_t> mine;
    for (int i = 0; i < 8; ++i)
    {
        mine.push_back(rig.fake.create(user));
        rig.fake.create(99); // another user's flow in between
    }
    rig.step(2);
    rig.autoAnswer = false;
    rig.startStitch(user);
    rig.fake.answerOnly(wire::tid::REQUEST_ORDER_SNAPSHOT); // page 1
    rig.fake.deliver(rig, rig.now);
    rig.fake.cancel(mine[0]);          // on page 1, cancelled between the pages
    rig.fake.fill(mine[4], 3 * SCALE); // on page 2, filled before page 2 is read
    rig.fake.create(user);             // above the cursor: on a later page
    rig.fake.create(99);
    rig.step(1);
    rig.fake.answerOnly(wire::tid::REQUEST_ORDER_SNAPSHOT); // page 2
    rig.fake.deliver(rig, rig.now);
    rig.fake.fill(mine[1], 10 * SCALE); // on page 1, filled in full between the pages
    rig.fake.fill(mine[7], 2 * SCALE);  // the user's own event is the last entry before the last page
    rig.step(1);
    rig.fake.answerOnly(wire::tid::REQUEST_ORDER_SNAPSHOT); // page 3
    rig.fake.deliver(rig, rig.now);
    rig.fake.fill(mine[2], 1 * SCALE); // after the last page: follows the result
    rig.step(1);
    for (int i = 0; i < 4 && !rig.stitch.pagesDone(); ++i)
    {
        rig.fake.answerOnly(wire::tid::REQUEST_ORDER_SNAPSHOT);
        rig.fake.deliver(rig, rig.now);
    }
    CHECK_MSG(rig.stitch.pagesDone(), "every page read");
    CHECK_MSG(rig.fake.submittedByTemplate[wire::tid::REQUEST_ORDER_SNAPSHOT] >= 3, "the user spans several pages");
    rig.fake.fill(mine[3], 4 * SCALE);
    rig.fake.cancel(mine[5]);
    rig.step(1);
    follow::SnapshotStitch::Result r;
    CHECK(follow::SnapshotStitch::Fold::DONE == rig.stitch.fold(rig.follower, user, r));
    CHECK(!rig.stitch.pagesDone() && 0 == rig.stitch.nextOrderId());
    CHECK_MSG(3 == r.following.size(), "the three events after the last page follow: " + std::to_string(r.following.size()));
    CHECK_MSG(r.folded.size() >= 5, "the events between the pages are folded: " + std::to_string(r.folded.size()));
    expectStitchedState(r, rig.fake, user);
}

// The fold waits while the follower has a gap open and finishes once it has caught up; it asks for the pages again
// when the window lost an event of the span.
TEST(follow_stitch_waits_and_restarts)
{
    {
        FollowRig rig;
        rig.start();
        rig.fake.create(5);
        rig.step(2);
        rig.autoAnswer = false;
        rig.startStitch(5);
        rig.fake.dropLive = true;
        rig.fake.create(99);
        rig.fake.dropLive = false;
        rig.fake.create(5); // shows the hole before the page reply arrives
        rig.fake.answerOnly(wire::tid::REQUEST_ORDER_SNAPSHOT);
        rig.fake.deliver(rig, rig.now);
        CHECK(rig.stitch.pagesDone() && rig.follower.gapOpen());
        follow::SnapshotStitch::Result r;
        CHECK_MSG(follow::SnapshotStitch::Fold::WAIT == rig.stitch.fold(rig.follower, 5, r), "no fold over a gap");
        const int caughtUp = rig.owner.caughtUp;
        rig.autoAnswer = true;
        rig.step(3);
        CHECK(!rig.follower.gapOpen() && rig.owner.caughtUp == caughtUp + 1);
        CHECK(follow::SnapshotStitch::Fold::DONE == rig.stitch.fold(rig.follower, 5, r));
        expectStitchedState(r, rig.fake, 5);
    }
    {
        follow::EventFollowerSettings s = followerSettings();
        s.eventWindow = 2;
        FollowRig rig(s);
        rig.start();
        rig.fake.create(5);
        rig.step(2);
        rig.autoAnswer = false;
        rig.startStitch(5);
        rig.fake.answerOnly(wire::tid::REQUEST_ORDER_SNAPSHOT);
        rig.fake.deliver(rig, rig.now);
        for (int i = 0; i < 4; ++i)
        {
            rig.fake.create(99); // the window (2 events) evicts events of the span
        }
        rig.step(1);
        CHECK(rig.stitch.pagesDone());
        follow::SnapshotStitch::Result r;
        CHECK_MSG(follow::SnapshotStitch::Fold::RESTART == rig.stitch.fold(rig.follower, 5, r),
            "a span the window lost is read again");
    }
}
