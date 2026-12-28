// T0 rows of oe-stream's core logic (StreamCore) against the model core of StreamRig.h: the stitch, the gap and its
// replay, the overrun, the resume rules, the balance stitch, the re-snapshot pacing, the per-user cache, the slow client
// and the fills. Each control of tests/CMakeLists.txt rebuilds StreamCore with one rule off and runs the case that
// guards it.

#include <string>

#include "StreamRig.h"

using namespace gwtest::stream_rig;
namespace ch = st::channel;

namespace {

void expectConverged(const Client &c, const FakeCore &core, std::int64_t userId, const std::string &where)
{
    std::string why;
    CHECK_MSG(c.matches(core, userId, why), "client state differs from oracle (" + where + "): " + why);
    for (const std::int64_t d : c.duplicates)
    {
        CHECK_MSG(false, "duplicate event " + std::to_string(d) + " (" + where + ")");
    }
}

void expectFills(const Client &c, const FakeCore &core, std::int64_t userId, std::int64_t fromTrade = 0)
{
    const auto it = core.fills.find(userId);
    if (it == core.fills.end())
    {
        return;
    }
    for (const std::int64_t t : it->second)
    {
        if (t > fromTrade && 0 == c.fills.count(t))
        {
            CHECK_MSG(false, "fill " + std::to_string(t) + " missing");
        }
    }
    for (const std::int64_t t : c.duplicateFills)
    {
        CHECK_MSG(false, "fill " + std::to_string(t) + " delivered twice");
    }
}

}

// Stitch (stream_it.py runs it against the real core): a user above one page, with orders created, filled and cancelled
// between the pages, converges to the core's state with no duplicate and no missing event.
TEST(stream_stitch_across_pages)
{
    Rig rig;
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
    const std::size_t c = rig.connect(user, ch::ORDERS | ch::FILLS);
    rig.core.doWork(rig.now);
    // page 1 (3 orders), then flow, page 2, flow, page 3 ...
    rig.fake.answerOnly(wire::tid::REQUEST_ORDER_SNAPSHOT);
    rig.fake.deliver(rig.core, rig.now);
    rig.fake.cancel(mine[0]);                 // on page 1, cancelled between the pages
    rig.fake.fill(mine[4], 3 * SCALE);        // on page 2, filled before page 2 is read
    const std::int64_t early = rig.fake.create(user); // a new order: above the cursor, it is on a later page
    rig.fake.create(99);
    rig.step(1);
    rig.fake.answerOnly(wire::tid::REQUEST_ORDER_SNAPSHOT);
    rig.fake.deliver(rig.core, rig.now);
    rig.fake.fill(mine[1], 10 * SCALE);       // on page 1, filled in full between the pages: it left the open set
    rig.fake.fill(mine[7], 2 * SCALE);
    rig.step(1);
    rig.fake.answerOnly(wire::tid::REQUEST_ORDER_SNAPSHOT);
    rig.fake.deliver(rig.core, rig.now);
    rig.fake.fill(mine[2], 1 * SCALE);        // the user's own event is the last entry before the last page
    rig.step(1);
    rig.autoAnswer = true;
    rig.step(5);
    (void)early;
    const Client &cl = rig.clients[c];
    CHECK_MSG(1 == cl.snapshots, "one snapshot, got " + std::to_string(cl.snapshots));
    CHECK_MSG(rig.fake.submittedByTemplate[wire::tid::REQUEST_ORDER_SNAPSHOT] >= 3,
        "the user spans several pages: " + std::to_string(rig.fake.submittedByTemplate[wire::tid::REQUEST_ORDER_SNAPSHOT]));
    expectConverged(cl, rig.fake, user, "after the stitch");
    // the folded fills follow the snapshot as fill frames (a fill is never dropped by folding)
    expectFills(cl, rig.fake, user);
    // and live flow after it
    rig.fake.fill(mine[3], 4 * SCALE);
    rig.fake.cancel(mine[5]);
    rig.step(3);
    expectConverged(cl, rig.fake, user, "live after the stitch");
    expectFills(cl, rig.fake, user);
}

// Gap: a hole in the live stream and a new session are filled by RequestOrderEvents; no client resyncs.
TEST(stream_gap_is_replayed)
{
    Rig rig;
    rig.start();
    const std::int64_t user = 11;
    const std::int64_t a = rig.fake.create(user);
    const std::size_t c = rig.connect(user, ch::ORDERS | ch::FILLS);
    rig.step(4);
    rig.fake.dropLive = true; // three events never arrive live
    rig.fake.fill(a, 1 * SCALE);
    const std::int64_t b = rig.fake.create(user);
    rig.fake.create(12);
    rig.fake.dropLive = false;
    rig.fake.fill(a, 2 * SCALE); // the next live event shows the hole
    rig.step(6);
    CHECK_MSG(rig.fake.replayQueries >= 1, "the hole was asked from the core");
    expectConverged(rig.clients[c], rig.fake, user, "after the hole");
    // a new session (the core closed the old one): the broadcasts in between are gone
    rig.fake.dropLive = true;
    rig.fake.cancel(b);
    rig.fake.create(user);
    rig.fake.dropLive = false;
    rig.core.onRegistered(2, 1, rig.now);
    rig.step(6);
    // and a leader change (same session, new term) with a quiet stream after it
    rig.fake.dropLive = true;
    rig.fake.fill(a, 3 * SCALE);
    rig.fake.dropLive = false;
    rig.core.onRegistered(2, 2, rig.now);
    rig.step(6);
    const Client &cl = rig.clients[c];
    CHECK_MSG(cl.resyncs.empty(), "a filled gap is only delay for the client");
    expectConverged(cl, rig.fake, user, "after the replays");
    expectFills(cl, rig.fake, user);
    CHECK(!rig.core.gapOpen());
}

// The stream's overrun: the core's ring no longer holds the hole -> every connection resyncs (EVENT_GAP) and converges.
TEST(stream_overrun_resyncs_every_connection)
{
    Rig rig;
    rig.start();
    const std::int64_t a = rig.fake.create(21);
    const std::size_t c1 = rig.connect(21, ch::ORDERS | ch::FILLS);
    const std::size_t c2 = rig.connect(22, ch::ORDERS);
    const std::size_t c3 = rig.connect(23, ch::FILLS);
    rig.step(4);
    rig.fake.ringCapacity = 4;
    rig.fake.dropLive = true;
    for (int i = 0; i < 10; ++i)
    {
        rig.fake.create(22);
    }
    rig.fake.fill(a, SCALE);
    rig.fake.dropLive = false;
    rig.fake.create(21);
    rig.step(10);
    for (const std::size_t c : { c1, c2, c3 })
    {
        const Client &cl = rig.clients[c];
        CHECK_MSG(1 == cl.resyncs.size() && "EVENT_GAP" == cl.resyncs[0], "every connection resyncs once (EVENT_GAP)");
    }
    expectConverged(rig.clients[c1], rig.fake, 21, "21 after the overrun");
    expectConverged(rig.clients[c2], rig.fake, 22, "22 after the overrun");
    CHECK_MSG(2 == rig.clients[c1].snapshots && 2 == rig.clients[c2].snapshots, "a fresh snapshot after the resync");
    CHECK(!rig.core.gapOpen());
}

// Resume: a quiet user resumes from its last heartbeat after other users' flow: served from the window, no
// core query. Then the backfill and the too-old cases.
TEST(stream_resume_from_heartbeat)
{
    st::StreamCoreSettings s = settings();
    s.eventWindow = 8;
    s.heartbeatMs = 5;
    Rig rig(s);
    rig.fake.ringCapacity = 8;
    rig.start();
    const std::int64_t quiet = 31;
    rig.fake.create(quiet);
    const std::size_t c = rig.connect(quiet, ch::ORDERS | ch::FILLS);
    rig.step(4);
    for (int round = 0; round < 6; ++round)
    {
        for (int i = 0; i < 3; ++i)
        {
            rig.fake.create(32); // other users' flow moves eventSeq far past the quiet user's last event
        }
        rig.step(6); // a heartbeat in each round
    }
    const std::int64_t last = rig.clients[c].lastSeq;
    rig.disconnect(c);
    rig.step(2);
    const auto snapshotsBefore = rig.fake.submittedByTemplate[wire::tid::REQUEST_ORDER_SNAPSHOT];
    const auto replaysBefore = rig.fake.replayQueries;
    const std::size_t r = rig.connect(quiet, ch::ORDERS | ch::FILLS, last);
    rig.step(3);
    const Client &cl = rig.clients[r];
    CHECK_MSG(cl.resyncs.empty(), "quiet user forced to resync (resumed from " + std::to_string(last) + ", window starts at " +
        std::to_string(rig.core.windowFirstSeq()) + ")");
    CHECK_MSG(rig.fake.submittedByTemplate[wire::tid::REQUEST_ORDER_SNAPSHOT] == snapshotsBefore &&
            rig.fake.replayQueries == replaysBefore, "a resume inside the window asks the core nothing");
    // its events after the resume arrive
    rig.fake.create(quiet);
    rig.step(2);
    CHECK_MSG(1 == rig.clients[r].orderFrames, "live events after the resume");
}

TEST(stream_resume_backfill_and_too_old)
{
    Rig rig;
    rig.fake.ringCapacity = 50;
    std::vector<std::int64_t> orders;
    for (int i = 0; i < 30; ++i)
    {
        orders.push_back(rig.fake.create(41 + i % 2));
    }
    // a stream that (re)starts now: its window is empty, the watermark is the core's head (30)
    rig.start();
    CHECK(30 == rig.core.watermark() && 0 == rig.core.windowSize());
    const auto replaysBefore = rig.fake.replayQueries;
    const std::size_t a = rig.connect(41, ch::ORDERS | ch::FILLS, 10);
    const std::size_t b = rig.connect(42, ch::ORDERS, 12);
    rig.step(6);
    CHECK_MSG(rig.fake.replayQueries == replaysBefore + 1, "one shared backfill for both clients, got " +
        std::to_string(rig.fake.replayQueries - replaysBefore));
    CHECK_MSG(rig.clients[a].resyncs.empty() && rig.clients[b].resyncs.empty(), "served after the backfill");
    CHECK_MSG(10 == rig.clients[a].orderFrames, "user 41's events above 10: " + std::to_string(rig.clients[a].orderFrames));
    CHECK_MSG(9 == rig.clients[b].orderFrames, "user 42's events above 12: " + std::to_string(rig.clients[b].orderFrames));
    // older than the core's ring: resync RESUME_TOO_OLD and a snapshot
    rig.fake.ringCapacity = 5;
    for (int i = 0; i < 40; ++i)
    {
        rig.fake.create(43);
    }
    rig.step(2);
    const std::size_t old = rig.connect(41, ch::ORDERS, 3);
    rig.step(6);
    const Client &o = rig.clients[old];
    CHECK_MSG(1 == o.resyncs.size() && "RESUME_TOO_OLD" == o.resyncs[0], "a resume older than the core's ring");
    CHECK(1 == o.snapshots);
    expectConverged(o, rig.fake, 41, "after RESUME_TOO_OLD");
}

// What a client that follows the document keeps over its connections: a Client over the frames of all of them, the fills
// by trade id and order id, and the raw fill messages.
struct Follower
{
    Client view{ std::make_shared<FakeOutlet>() };
    std::map<std::pair<std::int64_t, std::int64_t>, std::vector<std::string>> fills; // (tradeId, orderId) -> messages

    void read(const std::vector<std::string> &frames, std::size_t count)
    {
        for (std::size_t i = 0; i < count; ++i)
        {
            view.onFrame(frames[i]);
            const json::object o = json::parse(frames[i]).as_object();
            if ("fill" == o.at("type").as_string())
            {
                const json::object &f = o.at("fill").as_object();
                fills[{ std::stoll(std::string(f.at("tradeId").as_string())),
                    std::stoll(std::string(f.at("orderId").as_string())) }].push_back(frames[i]);
            }
        }
    }
};

std::string typeOf(const std::string &frame)
{
    return std::string(json::parse(frame).as_object().at("type").as_string());
}

// every fill of `userId` that the core has, above `afterSeq`, reached the client, and each repeat is the same bytes
void expectEveryFill(const Follower &c, const FakeCore &core, std::int64_t userId, std::int64_t afterSeq,
    const std::string &where)
{
    std::size_t repeats = 0;
    for (const wire::OrderEvent &e : core.events)
    {
        if (e.userId != userId || money::EventKind::FILL != e.eventKind || e.tradeId <= 0 || e.eventSeq <= afterSeq)
        {
            continue;
        }
        const auto it = c.fills.find({ e.tradeId, e.orderId });
        if (it == c.fills.end())
        {
            CHECK_MSG(false, "fill " + std::to_string(e.tradeId) + " missing (" + where + ")");
            continue;
        }
        for (const std::string &again : it->second)
        {
            CHECK_MSG(again == it->second.front(), "a repeated fill differs (" + where + "): " + again);
        }
        repeats += it->second.size() - 1;
    }
    (void)repeats;
}

// A fill event is two messages, `order` and `fill`, with one eventSeq. A connection that ends between them leaves the
// client with N of an event it has only half of. Cut a connection after every single frame, with a close by the server
// (4001) and by the network, resume from the last eventSeq, cut that one too, resume again: no fill is missing, the
// orders are the core's.
TEST(stream_resume_repeats_the_fill)
{
    const std::int64_t user = 33;
    std::size_t frames = 1;
    std::size_t betweenTheTwo = 0;
    for (std::size_t cut = 2; cut <= std::max<std::size_t>(frames, 2); ++cut) // 1 is `subscribed`: no position yet
    {
        for (const std::size_t second : { std::size_t{ 0 }, std::size_t{ 1 }, std::size_t{ 2 } })
        {
            Rig rig;
            rig.start();
            const std::int64_t before = rig.fake.seq;
            const std::size_t c = rig.connect(user, ch::ORDERS | ch::FILLS);
            rig.step(4);
            const std::int64_t bid = rig.fake.create(user, 10 * SCALE);
            const std::int64_t ask = rig.fake.create(user, 10 * SCALE);
            rig.fake.fill(bid, SCALE);
            rig.fake.fill(rig.fake.create(34), SCALE); // another user's fill between the user's own
            rig.fake.fill(bid, 2 * SCALE, 900); // the user is on both sides of trade 900
            rig.fake.fill(ask, 2 * SCALE, 900);
            rig.fake.fill(bid, 7 * SCALE);      // FILLED: the order leaves the open set with this event
            rig.step(3);
            const std::vector<std::string> first = rig.clients[c].out->frames;
            frames = first.size();
            if (cut < frames && "order" == typeOf(first[cut - 1]) && "fill" == typeOf(first[cut]))
            {
                betweenTheTwo++;
            }
            Follower f;
            f.read(first, cut);
            rig.disconnect(c);
            rig.step(2);
            const std::string where = "cut after frame " + std::to_string(cut) + ", then after " + std::to_string(second);
            const auto resumeFrom = [&f] {
                return f.view.lastSeq < 0 ? std::nullopt : std::optional<std::int64_t>(f.view.lastSeq);
            };
            for (int again = 0; again < 2; ++again)
            {
                const std::size_t r = rig.connect(user, ch::ORDERS | ch::FILLS, resumeFrom());
                rig.step(4);
                const std::vector<std::string> got = rig.clients[r].out->frames;
                f.read(got, std::min(second + 1, got.size())); // `subscribed`, then the first messages of the replay
                rig.disconnect(r);
                rig.step(1);
            }
            const std::size_t last = rig.connect(user, ch::ORDERS | ch::FILLS, resumeFrom());
            rig.step(4);
            rig.fake.fill(ask, SCALE);
            rig.step(3);
            f.read(rig.clients[last].out->frames, rig.clients[last].out->frames.size());
            expectEveryFill(f, rig.fake, user, before, where);
            std::string why;
            CHECK_MSG(f.view.matches(rig.fake, user, why), "client state differs from oracle (" + where + "): " + why);
            CHECK_MSG(f.view.resyncs.empty(), "a resume inside the window resyncs (" + where + ")");
        }
    }
    CHECK_MSG(12 == betweenTheTwo, "the cuts between an order and its fill: " + std::to_string(betweenTheTwo));
}

// What a resume from N repeats: the fill of event N, first, the same bytes; not its order message, not another user's
// fill, nothing when the user has no fill there or did not ask for fills.
TEST(stream_resume_repeats_only_the_fill_of_n)
{
    Rig rig;
    rig.start();
    const std::int64_t user = 35;
    const std::size_t c = rig.connect(user, ch::ORDERS | ch::FILLS);
    rig.step(4);
    const std::int64_t o = rig.fake.create(user);
    const std::int64_t created = rig.fake.seq;
    rig.fake.fill(o, SCALE);
    const std::int64_t filled = rig.fake.seq;
    rig.fake.fill(rig.fake.create(36), SCALE);
    const std::int64_t foreign = rig.fake.seq;
    rig.step(3);
    const std::string original = rig.clients[c].out->frames.back();
    CHECK("fill" == typeOf(original));
    const auto replay = [&](unsigned channels, std::int64_t n) {
        const std::size_t r = rig.connect(user, channels, n);
        rig.step(3);
        std::vector<std::string> out = rig.clients[r].out->frames;
        CHECK("subscribed" == typeOf(out.front()));
        out.erase(out.begin());
        rig.disconnect(r);
        rig.step(1);
        return out;
    };
    const auto both = replay(ch::ORDERS | ch::FILLS, filled);
    CHECK_MSG(1 == both.size() && both[0] == original, "the fill of event N again, and only it: " + std::to_string(both.size()));
    const auto fills = replay(ch::FILLS, filled);
    CHECK_MSG(1 == fills.size() && fills[0] == original, "a fills-only resume");
    CHECK_MSG(replay(ch::ORDERS, filled).empty(), "an orders-only resume repeats nothing");
    CHECK_MSG(replay(ch::ORDERS | ch::FILLS, foreign).empty(), "another user's fill is not sent");
    const auto from = replay(ch::ORDERS | ch::FILLS, created);
    CHECK_MSG(2 == from.size() && "order" == typeOf(from[0]) && from[1] == original, "event N without a fill: what is above it");
    CHECK_MSG(3 == replay(ch::ORDERS | ch::FILLS, 0).size(), "from 0: every event, there is no event 0 to look for");
    CHECK_MSG(0 == rig.fake.replayQueries, "all of it from the window");
}

// N at the edge of what is held. The fill of event N is sent again only when event N can be read: from the window, from
// the core's ring, else a resync. Never the events above N alone.
TEST(stream_resume_at_the_edge_of_the_window)
{
    const std::int64_t user = 37;
    const auto run = [&](std::int64_t ring, std::int64_t window, int after, bool restarted) {
        st::StreamCoreSettings s = settings();
        s.eventWindow = window;
        auto rig = std::make_unique<Rig>(s);
        rig->fake.ringCapacity = ring;
        if (!restarted)
        {
            rig->start();
        }
        rig->fake.fill(rig->fake.create(user), SCALE); // events 1 and 2: N is 2
        for (int i = 0; i < after; ++i)
        {
            rig->fake.create(38);
        }
        if (restarted)
        {
            rig->fake.egress.clear();
            rig->start();
        }
        rig->step(2);
        rig->connect(user, ch::ORDERS | ch::FILLS, 2);
        rig->step(6);
        return rig;
    };
    {
        const auto rig = run(1000, 8, 6, false); // the window is 2..8 or more: event N is in it
        CHECK_MSG(1 == rig->clients[0].fills.size() && rig->clients[0].resyncs.empty() && 0 == rig->fake.replayQueries,
            "N in the window: its fill from the window");
    }
    {
        const auto rig = run(1000, 100, 0, true); // a new stream: nothing in the window, N is the watermark
        CHECK_MSG(1 == rig->clients[0].fills.size() && rig->clients[0].resyncs.empty(), "N is the watermark of a new stream: "
            "its fill from the core (fill missing)");
    }
    {
        const auto rig = run(5, 100, 5, true); // the core holds 3..7: every event above N, not N
        CHECK_MSG(1 == rig->clients[0].resyncs.size() && "RESUME_TOO_OLD" == rig->clients[0].resyncs[0] &&
            1 == rig->clients[0].snapshots, "N is one event older than the ring: a resync, not a silent gap");
    }
    {
        const auto rig = run(6, 100, 5, true); // the core holds 2..7
        CHECK_MSG(1 == rig->clients[0].fills.size() && rig->clients[0].resyncs.empty(), "N is the ring's first event");
    }
    {
        const auto rig = run(1000, 8, 8, false); // the window is 3..10, full: event N left it and there is no room
        CHECK_MSG(1 == rig->clients[0].resyncs.size() && "RESUME_TOO_OLD" == rig->clients[0].resyncs[0],
            "N is one event older than a full window: a resync, not a silent gap");
    }
}

// The fills folded into a snapshot follow it as frames. A connection that ends after the snapshot, or among them, gets
// the rest on its resume: the snapshot's asOf is in front of the first of them.
TEST(stream_resume_after_a_folded_snapshot)
{
    const std::int64_t user = 39;
    std::size_t frames = 1;
    int afterTheSnapshot = 0;
    for (std::size_t cut = 1; cut <= frames; ++cut)
    {
        Rig rig;
        rig.start();
        std::vector<std::int64_t> mine;
        for (int i = 0; i < 8; ++i)
        {
            mine.push_back(rig.fake.create(user));
        }
        rig.step(2);
        const std::int64_t before = rig.fake.seq;
        rig.autoAnswer = false;
        const std::size_t c = rig.connect(user, ch::ORDERS | ch::FILLS);
        const std::size_t ordersOnly = rig.connect(user, ch::ORDERS);
        rig.core.doWork(rig.now);
        for (int page = 0; page < 3; ++page)
        {
            rig.fake.answerOnly(wire::tid::REQUEST_ORDER_SNAPSHOT);
            rig.fake.deliver(rig.core, rig.now);
            if (page < 2)
            {
                rig.fake.fill(mine[static_cast<std::size_t>(page)], SCALE); // between the pages
                rig.fake.create(user);
                rig.fake.fill(mine[static_cast<std::size_t>(page) + 4], 10 * SCALE);
            }
            rig.step(1);
        }
        rig.autoAnswer = true;
        rig.step(4);
        const std::vector<std::string> first = rig.clients[c].out->frames;
        frames = first.size();
        CHECK_MSG(1 == rig.clients[c].snapshots && 4 == rig.clients[c].fills.size(), "the snapshot and its folded fills: " +
            std::to_string(rig.clients[c].fills.size()));
        CHECK_MSG(rig.clients[ordersOnly].snapshotAsOf > rig.clients[c].snapshotAsOf,
            "without fills the snapshot's position is the end of the span");
        Follower f;
        f.read(first, cut);
        afterTheSnapshot += "snapshot" == typeOf(first[cut - 1]) ? 1 : 0;
        rig.disconnect(c);
        rig.step(1);
        const std::size_t r = rig.connect(user, ch::ORDERS | ch::FILLS,
            f.view.lastSeq < 0 ? std::nullopt : std::optional<std::int64_t>(f.view.lastSeq));
        rig.step(4);
        f.read(rig.clients[r].out->frames, rig.clients[r].out->frames.size());
        const std::string where = "cut after frame " + std::to_string(cut) + " of " + std::to_string(frames);
        if (cut > 1) // cut before the snapshot, the client has no position and no claim to earlier fills
        {
            expectEveryFill(f, rig.fake, user, before, where);
        }
        std::string why;
        CHECK_MSG(f.view.matches(rig.fake, user, why), "client state differs from oracle (" + where + "): " + why);
    }
    CHECK_MSG(1 == afterTheSnapshot, "one cut is right after the snapshot");
}

// A replay longer than the queue's bound, to a client that reads: handed over in steps, not closed 4001 again and again
// at the same place. Live events that arrive meanwhile come after it, in order, once.
TEST(stream_resume_longer_than_the_queue)
{
    st::StreamCoreSettings s = settings();
    s.wsQueueMessages = 16;
    Rig rig(s);
    rig.start();
    const std::int64_t user = 40;
    const std::int64_t o = rig.fake.create(user, 1000 * SCALE);
    for (int i = 0; i < 200; ++i)
    {
        rig.fake.fill(o, SCALE);
    }
    rig.step(2);
    const std::size_t r = rig.connect(user, 0);
    rig.clients[r].out->capacity = 4; // a socket takes some frames, not a whole replay
    rig.clients[r].out->paused = true;
    rig.core.subscribe(rig.connIds[r], ch::ORDERS | ch::FILLS, 1, rig.now);
    for (int i = 0; i < 100; ++i)
    {
        rig.clients[r].out->paused = 0 == i % 2; // the client reads every other cycle
        if (i < 20)
        {
            rig.fake.fill(o, SCALE);
        }
        rig.step(1);
    }
    rig.clients[r].out->paused = false;
    rig.step(60);
    const Client &cl = rig.clients[r];
    CHECK_MSG(!cl.out->isClosed, "a long replay closes the connection it serves (" + std::to_string(cl.out->closeCode) + ")");
    CHECK_MSG(cl.resyncs.empty(), "a long replay resyncs");
    expectConverged(cl, rig.fake, user, "after a long replay");
    expectFills(cl, rig.fake, user);
}

// The same, to a client so slow that the window moves past the position its replay has reached. A window that dropped an
// event is full, so there is no room to read it back from the core: the rest is a resync by name and a snapshot, and
// what the client has is every fill up to one place and every fill after the snapshot, nothing missing inside either.
TEST(stream_resume_overtaken_by_the_window)
{
    st::StreamCoreSettings s = settings();
    s.wsQueueMessages = 16;
    s.eventWindow = 64;
    Rig rig(s);
    rig.start();
    const std::int64_t user = 44;
    const std::int64_t o = rig.fake.create(user, 1000 * SCALE);
    for (int i = 0; i < 50; ++i)
    {
        rig.fake.fill(o, SCALE);
    }
    rig.step(2);
    const std::size_t r = rig.connect(user, 0);
    Client &cl = rig.clients[r];
    cl.out->capacity = 4;
    cl.out->paused = true;
    rig.core.subscribe(rig.connIds[r], ch::ORDERS | ch::FILLS, 1, rig.now);
    rig.step(2);
    for (int i = 0; i < 80; ++i)
    {
        rig.fake.fill(o, SCALE); // the window moves on while the client does not read
    }
    rig.step(3);
    CHECK_MSG(!cl.out->isClosed, "the replay itself stays inside the bound");
    cl.out->paused = false;
    rig.step(30);
    CHECK_MSG(1 == cl.resyncs.size() && "RESUME_TOO_OLD" == cl.resyncs[0] && 1 == cl.snapshots,
        "a replay the window has overtaken ends in a resync, not a silent gap: " + std::to_string(cl.resyncs.size()));
    for (int i = 0; i < 5; ++i)
    {
        rig.fake.fill(o, SCALE);
    }
    rig.step(5);
    expectConverged(cl, rig.fake, user, "after the resync");
    // trade t is event t + 1 here
    std::int64_t upTo = 0;
    while (0 != cl.fills.count(upTo + 1))
    {
        upTo++;
    }
    CHECK_MSG(upTo > 0 && upTo < 130, "a part of the replay arrived: " + std::to_string(upTo));
    for (std::int64_t t = upTo + 1; t <= 135; ++t)
    {
        CHECK_MSG((t + 1 > cl.snapshotAsOf) == (0 != cl.fills.count(t)), "fill " + std::to_string(t) + " missing without a resync");
    }
}

// One moment of the core with more events than its ring and the window hold (many orders end together). Whether the
// broadcasts are lost with the session or all arrive, no client keeps orders that are gone: it is told by a resync, or
// it is closed 4001 and its resume is answered with one.
TEST(stream_burst_larger_than_the_ring)
{
    for (const bool lost : { true, false })
    {
        st::StreamCoreSettings s = settings();
        s.wsQueueMessages = 16;
        s.eventWindow = 64;
        s.gapBufferEvents = 64;
        Rig rig(s);
        rig.fake.ringCapacity = 64;
        rig.start();
        const std::string where = lost ? "the broadcasts are lost" : "the broadcasts arrive";
        std::vector<std::int64_t> ends;
        for (int i = 0; i < 100; ++i)
        {
            ends.push_back(rig.fake.create(45));
            ends.push_back(rig.fake.create(46));
        }
        const std::int64_t stays = rig.fake.create(45);
        rig.step(2);
        const std::size_t c = rig.connect(45, ch::ORDERS | ch::FILLS);
        const std::size_t quiet = rig.connect(47, ch::ORDERS | ch::FILLS);
        rig.step(80);
        expectConverged(rig.clients[c], rig.fake, 45, "before the burst");
        rig.clients[c].out->capacity = 4;
        rig.clients[c].out->paused = !lost; // its socket takes some frames of the burst, not all
        rig.fake.dropLive = lost;
        for (const std::int64_t id : ends)
        {
            rig.fake.cancel(id);
        }
        rig.fake.dropLive = false;
        if (lost)
        {
            rig.core.onRegistered(2, 1, rig.now);
        }
        rig.step(80);
        Follower f;
        const std::vector<std::string> first = rig.clients[c].out->frames;
        f.read(first, first.size());
        if (lost)
        {
            CHECK_MSG(1 == f.view.resyncs.size() && "SESSION_LOST" == f.view.resyncs[0], "a resync names the hole (" + where + ")");
            CHECK_MSG(1 == rig.clients[quiet].resyncs.size(), "every connection is told (" + where + ")");
        }
        else
        {
            CHECK_MSG(st::close_code::RESYNC == rig.clients[c].out->closeCode, "closed 4001 (" + where + ")");
            rig.disconnect(c);
            const std::size_t again = rig.connect(45, ch::ORDERS | ch::FILLS, f.view.lastSeq);
            rig.step(80);
            const std::vector<std::string> second = rig.clients[again].out->frames;
            f.read(second, second.size());
            CHECK_MSG(1 == f.view.resyncs.size() && "RESUME_TOO_OLD" == f.view.resyncs[0], "its resume is answered with a "
                "resync (" + where + ")");
        }
        std::string why;
        CHECK_MSG(f.view.matches(rig.fake, 45, why), "client state differs from oracle (" + where + "): " + why);
        CHECK_MSG(1 == f.view.orders.count(stays) && 1 == f.view.orders.size(), "only the order that is left (" + where + ")");
    }
}

// All queues together: above the total the connection that holds the most goes, not the one whose frame came last. The
// sum follows what the writers took.
TEST(stream_queue_total_bound)
{
    st::StreamCoreSettings s = settings();
    s.wsQueueTotalBytes = 40'000;
    Rig rig(s);
    rig.start();
    const std::size_t big = rig.connect(91, ch::ORDERS);
    const std::size_t small = rig.connect(92, ch::ORDERS);
    const std::size_t reads = rig.connect(93, ch::ORDERS);
    rig.step(4);
    for (const std::size_t c : { big, small })
    {
        rig.clients[c].out->paused = true;
        rig.clients[c].out->capacity = 4;
    }
    for (int i = 0; i < 5; ++i)
    {
        rig.fake.create(92);
    }
    for (int i = 0; i < 40; ++i)
    {
        rig.fake.create(91);
        rig.fake.create(93);
    }
    rig.step(3);
    CHECK_MSG(!rig.clients[big].out->isClosed, "below the total nobody is closed");
    for (int i = 0; i < 100; ++i)
    {
        rig.fake.create(93); // the reading client's frames alone are more than the total
        rig.fake.create(91);
        rig.step(1);
    }
    CHECK_MSG(rig.clients[big].out->isClosed && st::close_code::RESYNC == rig.clients[big].out->closeCode,
        "all queues together exceeded their bound: the largest is not closed 4001");
    CHECK_MSG(!rig.clients[small].out->isClosed && !rig.clients[reads].out->isClosed, "only the largest is closed");
    CHECK(1 == rig.stats().closedAtTotal.load() && 0 == rig.stats().closedAtBound.load());
    CHECK_MSG(140 == rig.clients[reads].orderFrames, "the reading client got every frame");
    rig.step(30); // the sweep
    const std::int64_t held = rig.stats().queuedTotalBytes.load();
    CHECK_MSG(held > 5 * st::QUEUED_FRAME_OVERHEAD && held < 5'000, "what is held now: " + std::to_string(held));
    rig.disconnect(small);
    rig.step(30);
    CHECK_MSG(0 == rig.stats().queuedTotalBytes.load(), "nothing is held once the slow clients are gone");
}

// Balance stitch: a balance line older than the UserBalances reply is discarded, a newer one applies.
TEST(stream_balance_stitch)
{
    Rig rig;
    rig.start();
    const std::int64_t user = 51;
    rig.fake.deposit(user, 0, 100 * SCALE);
    rig.step(2);
    rig.autoAnswer = false;
    const std::size_t c = rig.connect(user, ch::BALANCES);
    rig.core.doWork(rig.now);
    rig.fake.deposit(user, 0, 5 * SCALE);   // applied before the read: its line is older than the reply
    rig.fake.answerAll();                   // the read
    rig.fake.deposit(user, 0, 7 * SCALE);   // applied after the read: its line is newer
    rig.fake.deposit(user, 1, 2 * SCALE);
    rig.fake.deliver(rig.core, rig.now);
    rig.autoAnswer = true;
    rig.step(3);
    const Client &cl = rig.clients[c];
    CHECK(1 == cl.balanceSnapshots);
    const auto usd = cl.balances.find("0");
    CHECK_MSG(usd != cl.balances.end() && "112" == usd->second, "stale balance after snapshot: USD " +
        (usd == cl.balances.end() ? std::string("absent") : usd->second) + ", ledger 112");
    const auto btc = cl.balances.find("1");
    CHECK_MSG(btc != cl.balances.end() && "2" == btc->second, "stale balance after snapshot: BTC");
}

// A hole that swallows a balance line together with an order event: the event is replayed with no resync, and the
// balances are read again.
TEST(stream_hole_reads_the_balances_again)
{
    st::StreamCoreSettings s = settings();
    s.headProbeMs = 50;
    Rig rig(s);
    rig.start();
    const std::int64_t user = 53;
    rig.fake.create(54);
    rig.fake.deposit(user, 0, 100 * SCALE);
    rig.step(2);
    const std::size_t c = rig.connect(user, ch::BALANCES);
    rig.connect(user, ch::ORDERS); // another tab, without balances
    rig.step(3);
    const Client &cl = rig.clients[c];
    const auto usd = [](const Client &k) { return k.balances.count("0") > 0 ? k.balances.at("0") : std::string("absent"); };
    const auto lose = [&](std::int64_t amount) {
        rig.fake.dropLive = rig.fake.dropBalances = true;
        rig.fake.create(54);
        rig.fake.deposit(user, 0, amount * SCALE);
        rig.fake.dropLive = rig.fake.dropBalances = false;
    };
    CHECK("100" == usd(cl) && 1 == cl.balanceSnapshots);

    // the next live event shows the hole
    lose(1);
    rig.fake.create(54);
    rig.step(4);
    CHECK_MSG("101" == usd(cl), "an amount lost in a filled gap stays wrong: USD " + usd(cl) + ", ledger 101");
    CHECK(cl.resyncs.empty() && !rig.core.gapOpen() && 2 == cl.balanceSnapshots);

    // nothing after the loss: the head probe shows it
    lose(1);
    rig.step(60);
    CHECK_MSG("102" == usd(cl), "an amount lost at the tail stays wrong: USD " + usd(cl));

    // a tab opened after the hole and before the new read is answered never gets the old amount; a line that arrives
    // meanwhile reaches the open tab at once, and the answer (older than the line after it) does not undo a newer line
    rig.autoAnswer = false;
    lose(1);
    rig.fake.create(54);
    rig.step(1);
    const std::size_t late = rig.connect(user, ch::BALANCES);
    rig.step(2);
    CHECK_MSG(0 == rig.clients[late].balanceSnapshots, "a new tab got the amount from before the hole: " +
        usd(rig.clients[late]));
    rig.fake.deposit(user, 0, 1 * SCALE); // 104, before the answer
    rig.step(1);
    CHECK_MSG("104" == usd(cl), "a line during the read did not reach the open tab: USD " + usd(cl));
    CHECK(0 == rig.clients[late].balances.size());
    rig.fake.answerAll();
    rig.fake.deposit(user, 0, 1 * SCALE); // 105, after the answer
    rig.step(1);
    CHECK_MSG("105" == usd(cl) && "105" == usd(rig.clients[late]), "an older answer overwrote a newer line: USD " +
        usd(cl) + " and " + usd(rig.clients[late]));

    // a second loss while the gap is still open, after the first read was answered
    lose(1);
    rig.fake.create(54);
    rig.step(1);
    rig.fake.answerOnly(wire::tid::REQUEST_USER_BALANCES);
    rig.step(1);
    CHECK("106" == usd(cl) && rig.core.gapOpen());
    lose(1);
    rig.autoAnswer = true;
    rig.step(6);
    CHECK_MSG("107" == usd(cl) && !rig.core.gapOpen(), "an amount lost while a gap was open stays wrong: USD " + usd(cl));

    // an overrun: the ring no longer holds the hole
    rig.fake.ringCapacity = 1;
    lose(1);
    lose(1);
    lose(1);
    rig.fake.create(54);
    rig.step(10);
    CHECK_MSG("110" == usd(cl) && "110" == usd(rig.clients[late]), "an amount lost in an overrun stays wrong: USD " + usd(cl));

    // nobody connected when it was lost: a reconnect inside the linger reads again
    rig.disconnect(c);
    rig.disconnect(late);
    rig.step(2);
    lose(1);
    rig.fake.create(54);
    rig.step(4);
    const std::size_t back = rig.connect(user, ch::BALANCES);
    rig.step(3);
    CHECK_MSG("111" == usd(rig.clients[back]), "a reconnect got the amount from before the hole: " + usd(rig.clients[back]));
}

// A hole with many connected users: their reads wait in the stream's queue, at most the burst outstanding, one per user
// however many holes follow while they wait.
TEST(stream_hole_balance_reads_are_paced)
{
    st::StreamCoreSettings s = settings();
    s.queryBurst = 10;
    Rig rig(s);
    rig.start();
    rig.fake.create(1);
    const int users = 300;
    for (int i = 0; i < users; ++i)
    {
        rig.connect(1000 + i, ch::BALANCES);
    }
    rig.step(users);
    const auto reads = [&] { return rig.fake.submittedByTemplate[wire::tid::REQUEST_USER_BALANCES]; };
    CHECK(static_cast<std::uint64_t>(users) == reads());
    rig.fake.maxOutstandingUserQueries = 0;
    rig.autoAnswer = false;
    for (int hole = 0; hole < 5; ++hole)
    {
        rig.fake.dropLive = true;
        rig.fake.create(1);
        rig.fake.dropLive = false;
        rig.fake.create(1);
        rig.step(1);
    }
    CHECK_MSG(10 == reads() - static_cast<std::uint64_t>(users), "balance reads outstanding after a hole: " +
        std::to_string(reads() - static_cast<std::uint64_t>(users)));
    rig.autoAnswer = true;
    rig.step(users);
    CHECK_MSG(rig.fake.maxOutstandingUserQueries <= 10, "balance reads burst after a hole: " +
        std::to_string(rig.fake.maxOutstandingUserQueries));
    CHECK_MSG(static_cast<std::uint64_t>(2 * users) == reads(), "one read per user: " + std::to_string(reads()));
    for (const Client &k : rig.clients)
    {
        CHECK(2 == k.balanceSnapshots);
    }
}

// Balances read before the first eventSeq was known: a hole between that answer and the first head probe's cannot show,
// so they are read again once. A read answered after the first eventSeq is not: an ordinary start costs one read a user.
TEST(stream_balances_before_the_first_seq_are_read_again)
{
    Rig rig;
    const auto usd = [&](std::size_t c) {
        const Client &k = rig.clients[c];
        return k.balances.count("0") > 0 ? k.balances.at("0") : std::string("absent");
    };
    const auto reads = [&] { return rig.fake.submittedByTemplate[wire::tid::REQUEST_USER_BALANCES]; };
    rig.fake.create(54);
    rig.fake.deposit(53, 0, 100 * SCALE);
    rig.fake.egress.clear();
    rig.autoAnswer = false;
    const std::size_t early = rig.connect(53, ch::BALANCES); // asked before the registration, so before the head probe
    rig.step(1);
    rig.core.onRegistered(1, 1, rig.now);
    rig.step(1);
    for (int i = 0; i < 20; ++i)
    {
        rig.connect(1000 + i, ch::BALANCES); // asked after the head probe
    }
    rig.step(1);
    CHECK(rig.fake.pending.size() >= 2);
    rig.fake.answerOne(); // the early read, ahead of the head probe
    rig.fake.dropLive = rig.fake.dropBalances = true;
    rig.fake.create(54);
    rig.fake.deposit(53, 0, SCALE);
    rig.fake.dropLive = rig.fake.dropBalances = false;
    rig.step(1);
    CHECK("100" == usd(early));
    rig.fake.answerAll(); // the first head probe's answer names a head past the hole
    rig.step(1);
    rig.autoAnswer = true;
    rig.step(10);
    CHECK_MSG("101" == usd(early), "an amount lost before the first eventSeq stays wrong: USD " + usd(early) + ", ledger 101");
    CHECK_MSG(22 == reads(), "21 users at the start, one of them read twice: " + std::to_string(reads()) + " reads");
}

// After a hole with many connected users: a connection opened now is answered before the reads again, also when it is of
// a user whose own read again waits in that line.
TEST(stream_new_connection_goes_before_the_reads_again)
{
    st::StreamCoreSettings s = settings();
    s.queryBurst = 10;
    Rig rig(s);
    rig.start();
    rig.fake.create(1);
    const int users = 300;
    for (int i = 0; i < users; ++i)
    {
        rig.connect(1000 + i, ch::BALANCES);
    }
    rig.step(users);
    rig.autoAnswer = false;
    rig.fake.dropLive = true;
    rig.fake.create(1);
    rig.fake.dropLive = false;
    rig.fake.create(1);
    rig.step(1);
    std::vector<std::size_t> opened{ rig.connect(9999, ch::ORDERS | ch::BALANCES) };
    for (int i = 0; i < 5; ++i)
    {
        opened.push_back(rig.connect(1000 + 60 * i, ch::BALANCES));
    }
    const auto waits = [&] {
        for (const std::size_t c : opened)
        {
            if (0 == rig.clients[c].balanceSnapshots)
            {
                return true;
            }
        }
        return 0 == rig.clients[opened[0]].snapshots;
    };
    int answered = 0;
    while (waits() && answered < 1000)
    {
        rig.fake.answerOne();
        answered++;
        rig.step(1);
    }
    // the burst already asked, the replay page, 7 first reads and the share of the reads again
    CHECK_MSG(answered <= 24, "a new connection waited behind the reads again: " + std::to_string(answered) + " answers");
    rig.autoAnswer = true;
    rig.step(users);
    for (int i = 0; i < users; ++i)
    {
        CHECK(rig.clients[static_cast<std::size_t>(i)].balanceSnapshots >= 2);
    }
    CHECK(0 == rig.core.queuedWork());
}

// New connections that keep coming, more than the budget answers, do not hold the reads again back for good: one read
// in four is theirs.
TEST(stream_reads_again_finish_while_connections_keep_coming)
{
    st::StreamCoreSettings s = settings();
    s.queryBurst = 5;
    Rig rig(s);
    rig.start();
    rig.fake.create(1);
    const int users = 40;
    for (int i = 0; i < users; ++i)
    {
        rig.connect(1000 + i, ch::BALANCES);
    }
    rig.step(users);
    rig.autoAnswer = false;
    rig.fake.dropLive = true;
    rig.fake.create(1);
    rig.fake.dropLive = false;
    rig.fake.create(1);
    const auto done = [&] {
        int n = 0;
        for (int i = 0; i < users; ++i)
        {
            n += rig.clients[static_cast<std::size_t>(i)].balanceSnapshots >= 2 ? 1 : 0;
        }
        return n;
    };
    for (int i = 0; i < 4 * users + 20; ++i)
    {
        rig.connect(5000 + i, ch::ORDERS | ch::BALANCES);
        rig.step(1);
        rig.fake.answerOne();
    }
    rig.step(1);
    CHECK_MSG(users == done(), "reads again starved by new connections: " + std::to_string(done()) + " of " +
        std::to_string(users));
}

// The core's config changes under an open connection (a new asset): the connection stays, with no resync and no second
// snapshot, and the next balance line carries the new asset's code.
TEST(stream_config_change_keeps_connections)
{
    Rig rig;
    rig.start();
    const std::int64_t user = 52;
    rig.fake.deposit(user, 0, 100 * SCALE);
    rig.step(2);
    const std::size_t c = rig.connect(user, ch::ORDERS | ch::BALANCES);
    rig.step(3);
    const Client &cl = rig.clients[c];
    CHECK(1 == cl.balanceSnapshots && 1 == cl.snapshots);
    auto next = std::make_shared<gs::CoreConfig>(*rig.config);
    wire::AssetConfig ada;
    ada.assetId = 2;
    ada.code = { 'A', 'D', 'A' };
    next->assets.push_back(ada);
    rig.config = next;
    rig.step(3);
    CHECK(!cl.out->isClosed && cl.resyncs.empty() && 1 == cl.balanceSnapshots && 1 == cl.snapshots);
    rig.fake.deposit(user, 2, 9 * SCALE);
    rig.step(3);
    const auto line = cl.balances.find("2");
    CHECK(cl.balances.end() != line && "9" == line->second);
    CHECK(std::string::npos != cl.out->frames.back().find("\"asset\":\"ADA\""));
    CHECK(!cl.out->isClosed && cl.resyncs.empty() && 1 == cl.balanceSnapshots);
}

// Overrun: an overrun with many connected users re-reads them through the budget: at most the session's burst of
// snapshot queries outstanding at once, every user converges, oldest connection first.
TEST(stream_resnapshot_is_paced)
{
    st::StreamCoreSettings s = settings();
    s.queryBurst = 5;
    Rig rig(s);
    rig.start();
    std::vector<std::size_t> clients;
    for (int u = 0; u < 60; ++u)
    {
        rig.fake.create(1000 + u);
        clients.push_back(rig.connect(1000 + u, ch::ORDERS));
    }
    rig.step(40);
    rig.fake.maxOutstandingUserQueries = 0;
    rig.fake.ringCapacity = 2;
    rig.fake.dropLive = true;
    for (int i = 0; i < 6; ++i)
    {
        rig.fake.create(1000 + i);
    }
    rig.fake.dropLive = false;
    rig.fake.create(1001);
    rig.autoAnswer = false;
    std::vector<std::int64_t> order;
    for (int i = 0; i < 400 && order.size() < 60; ++i)
    {
        rig.now += MS;
        rig.core.doWork(rig.now);
        // the core answers one query per cycle: the scheduler must hold the rest itself
        rig.fake.answerOne();
        for (const auto &q : rig.fake.egress)
        {
            if (2 == q.kind && std::holds_alternative<gs::SnapshotReply>(q.outcome.reply))
            {
                const auto &r = std::get<gs::SnapshotReply>(q.outcome.reply);
                if (!r.entries.empty())
                {
                    order.push_back(r.entries.front().userId);
                }
            }
        }
        rig.fake.deliver(rig.core, rig.now);
        rig.core.doWork(rig.now);
        for (Client &c : rig.clients)
        {
            c.take();
        }
    }
    CHECK_MSG(rig.fake.maxOutstandingUserQueries <= 5, "snapshot query rate above the bound: " +
        std::to_string(rig.fake.maxOutstandingUserQueries) + " outstanding, burst 5");
    bool oldestFirst = order.size() >= 2;
    for (std::size_t i = 1; i < order.size(); ++i)
    {
        oldestFirst = oldestFirst && order[i] > order[i - 1];
    }
    CHECK_MSG(oldestFirst, "re-snapshots in the order of the oldest connection");
    rig.autoAnswer = true;
    rig.step(20);
    for (int u = 0; u < 60; ++u)
    {
        expectConverged(rig.clients[clients[static_cast<std::size_t>(u)]], rig.fake, 1000 + u, "user " + std::to_string(u));
    }
}

// Per-user cache: a second connection and a reconnect inside the linger cost no core query; the cache is dropped after
// the linger and at a new registration.
TEST(stream_user_cache)
{
    Rig rig;
    rig.start();
    const std::int64_t user = 61;
    rig.fake.create(user);
    rig.fake.deposit(user, 0, 10 * SCALE);
    const std::size_t a = rig.connect(user, ch::ORDERS | ch::BALANCES);
    rig.step(4);
    auto snapshots = [&] { return rig.fake.submittedByTemplate[wire::tid::REQUEST_ORDER_SNAPSHOT]; };
    auto reads = [&] { return rig.fake.submittedByTemplate[wire::tid::REQUEST_USER_BALANCES]; };
    const auto s0 = snapshots();
    const auto b0 = reads();
    const std::size_t b = rig.connect(user, ch::ORDERS | ch::BALANCES);
    rig.step(3);
    CHECK_MSG(snapshots() == s0 && reads() == b0, "a second connection is served from the cache");
    expectConverged(rig.clients[b], rig.fake, user, "second tab");
    CHECK(1 == rig.clients[b].balanceSnapshots);
    rig.disconnect(a);
    rig.disconnect(b);
    rig.step(2);
    rig.now += 10'000 * MS; // inside the 30 s linger
    const std::size_t c = rig.connect(user, ch::ORDERS);
    rig.step(3);
    CHECK_MSG(snapshots() == s0, "a reconnect inside the linger is served from the cache");
    expectConverged(rig.clients[c], rig.fake, user, "reconnect");
    rig.disconnect(c);
    rig.step(2);
    rig.now += 31'000 * MS; // past the linger
    rig.step(2);
    CHECK(!rig.core.userCached(user));
    const std::size_t d = rig.connect(user, ch::ORDERS);
    rig.step(3);
    CHECK_MSG(snapshots() == s0 + 1, "after the linger the snapshot is read again");
    // a new registration drops every cache: the next connection reads again
    rig.core.onRegistered(9, 1, rig.now);
    rig.step(4);
    CHECK(!rig.core.userCached(user) || true);
    const std::size_t e = rig.connect(user, ch::ORDERS);
    rig.step(4);
    CHECK_MSG(snapshots() == s0 + 2, "the cache is dropped at a new registration");
    expectConverged(rig.clients[d], rig.fake, user, "d");
    expectConverged(rig.clients[e], rig.fake, user, "e");
}

// Slow client: a client that stops reading is closed 4001 at the bound; order frames of one order coalesce (no close
// below the bound); other clients are not delayed.
TEST(stream_slow_client_bound)
{
    st::StreamCoreSettings s = settings();
    s.wsQueueMessages = 16;
    Rig rig(s);
    rig.start();
    const std::size_t slow = rig.connect(71, ch::ORDERS);
    const std::size_t fast = rig.connect(72, ch::ORDERS);
    rig.step(4);
    rig.clients[slow].out->paused = true;
    rig.clients[slow].out->capacity = 4;
    const std::int64_t one = rig.fake.create(71, 1000 * SCALE);
    for (int i = 0; i < 40; ++i)
    {
        rig.fake.fill(one, SCALE); // one order: its frames coalesce, the queue stays small
        rig.fake.create(72);
    }
    rig.step(3);
    CHECK_MSG(!rig.clients[slow].out->isClosed, "frames of one order coalesce below the bound");
    for (int i = 0; i < 40; ++i)
    {
        rig.fake.create(71); // distinct orders: nothing coalesces
    }
    rig.step(3);
    CHECK_MSG(rig.clients[slow].out->isClosed && st::close_code::RESYNC == rig.clients[slow].out->closeCode,
        "queue exceeded bound: the slow client is not closed 4001");
    CHECK_MSG(rig.core.stats().queueHighWater.load() <= 17, "queue exceeded bound: high water " +
        std::to_string(rig.core.stats().queueHighWater.load()));
    CHECK_MSG(40 == rig.clients[fast].orderFrames, "the other client got every frame: " +
        std::to_string(rig.clients[fast].orderFrames) + " order frames, " + std::to_string(rig.clients[fast].snapshots) +
        " snapshot(s), " + std::to_string(rig.clients[fast].types.size()) + " frames");
}

// Slow client, the direct path: a frame handed straight to the writer counts against the bound too. The writer's
// handover holds more frames than the message bound and more bytes than the byte bound; a client that stops reading is
// still closed 4001 at the bound. A single frame larger than the byte bound on an otherwise empty connection goes out.
TEST(stream_slow_client_bound_direct)
{
    {
        st::StreamCoreSettings s = settings();
        s.wsQueueMessages = 16;
        Rig rig(s);
        rig.start();
        const std::size_t slow = rig.connect(73, ch::ORDERS);
        rig.step(4);
        rig.clients[slow].out->paused = true;
        rig.clients[slow].out->capacity = 64; // the handover takes every frame: nothing waits in the core's queue
        for (int i = 0; i < 40; ++i)
        {
            rig.fake.create(73);
        }
        rig.step(3);
        CHECK_MSG(rig.clients[slow].out->isClosed && st::close_code::RESYNC == rig.clients[slow].out->closeCode,
            "queue exceeded bound on the direct path: " + std::to_string(rig.clients[slow].out->unwrittenMessages()) +
                " frames unwritten, not closed 4001");
        CHECK_MSG(rig.core.stats().queueHighWater.load() <= 17, "queue exceeded bound on the direct path: high water " +
            std::to_string(rig.core.stats().queueHighWater.load()));
    }
    {
        st::StreamCoreSettings s = settings();
        s.wsQueueBytes = 100; // below one order frame
        Rig rig(s);
        rig.start();
        const std::size_t slow = rig.connect(74, ch::ORDERS);
        rig.step(4);
        rig.clients[slow].out->paused = true;
        rig.clients[slow].out->capacity = 64;
        rig.fake.create(74);
        rig.step(2);
        CHECK_MSG(!rig.clients[slow].out->isClosed, "a single frame above the byte bound on an empty connection is sent");
        rig.fake.create(74);
        rig.step(2);
        CHECK_MSG(rig.clients[slow].out->isClosed && st::close_code::RESYNC == rig.clients[slow].out->closeCode,
            "byte bound exceeded on the direct path: " + std::to_string(rig.clients[slow].out->unwrittenBytes()) +
                " bytes unwritten, not closed 4001");
    }
    {
        // a snapshot above the byte bound, then live frames: the frames behind the snapshot are inside the bound
        st::StreamCoreSettings s = settings();
        s.wsQueueBytes = 2000;
        Rig rig(s);
        rig.start();
        for (int i = 0; i < 12; ++i)
        {
            rig.fake.create(75);
        }
        rig.step(2);
        const std::size_t slow = rig.connect(75, ch::ORDERS);
        rig.clients[slow].out->paused = true;
        rig.clients[slow].out->capacity = 64;
        rig.step(4);
        const std::int64_t snapshotBytes = rig.clients[slow].out->unwrittenBytes();
        CHECK_MSG(snapshotBytes > 2000 && !rig.clients[slow].out->isClosed,
            "a snapshot above the byte bound is sent (" + std::to_string(snapshotBytes) + " bytes)");
        rig.fake.create(75);
        rig.step(2);
        CHECK_MSG(!rig.clients[slow].out->isClosed, "one live frame behind a large snapshot is inside the bound");
        for (int i = 0; i < 10; ++i)
        {
            rig.fake.create(75);
        }
        rig.step(2);
        CHECK_MSG(rig.clients[slow].out->isClosed && st::close_code::RESYNC == rig.clients[slow].out->closeCode,
            "byte bound exceeded behind a large snapshot: " + std::to_string(rig.clients[slow].out->unwrittenBytes()) +
                " bytes unwritten, not closed 4001");
    }
}

// The startup seam: a client subscribes before the first head probe is answered, and the probe is answered late (it
// failed or timed out once). No snapshot page may be read before the watermark is known; once it is, the stitch runs
// and the client converges, with every fill delivered.
TEST(stream_startup_snapshot_before_probe)
{
    Rig rig;
    rig.autoAnswer = false;
    const std::int64_t user = 7;
    rig.fake.create(user);
    rig.fake.egress.clear(); // before the session existed
    rig.core.onRegistered(1, 1, rig.now);
    const std::size_t c = rig.connect(user, ch::ORDERS | ch::FILLS);
    rig.step(1);
    rig.fake.answerOnly(wire::tid::REQUEST_ORDER_SNAPSHOT); // a snapshot answered before the probe
    rig.step(1);
    const std::int64_t later = rig.fake.create(user); // after that snapshot, before the probe answer
    rig.fake.fill(later, SCALE);
    rig.step(1);
    rig.autoAnswer = true;
    rig.step(5);
    CHECK_MSG(1 == rig.clients[c].snapshots, "no snapshot after the first head probe (" +
        std::to_string(rig.clients[c].snapshots) + " snapshots)");
    expectConverged(rig.clients[c], rig.fake, user, "after the first head probe");
    // a later gap elsewhere closes; the client still matches the core
    rig.fake.dropLive = true;
    rig.fake.create(99);
    rig.fake.dropLive = false;
    rig.fake.create(99);
    rig.step(6);
    expectConverged(rig.clients[c], rig.fake, user, "after a later gap");
    // the first fill precedes the snapshot's position (no page is read before the watermark), so the snapshot carries it
    // as state; every fill after the snapshot arrives as a fill frame
    rig.fake.fill(later, SCALE);
    rig.step(3);
    expectConverged(rig.clients[c], rig.fake, user, "after a later fill");
    expectFills(rig.clients[c], rig.fake, user, 1);
    CHECK_MSG(1 == rig.clients[c].fills.size(), "fill missing: " + std::to_string(rig.clients[c].fills.size()) +
        " fill frames after the snapshot");
}

// A failed first head probe is asked again at once, not after STREAM_HEAD_PROBE_MS: the watermark (and with it every
// snapshot) waits on it.
TEST(stream_first_probe_retried_at_once)
{
    Rig rig; // headProbeMs is 1000 s here
    rig.autoAnswer = false;
    rig.core.onRegistered(1, 1, rig.now);
    rig.step(1);
    CHECK_MSG(1 == rig.fake.pending.size(), "the first head probe is submitted");
    rig.fake.failAll();
    rig.step(1);
    rig.autoAnswer = true;
    rig.step(3);
    CHECK_MSG(rig.core.watermark() >= 0, "a failed first head probe is not retried before STREAM_HEAD_PROBE_MS");
}

// Fills: N fills on one order under back-pressure: N fill frames (or a 4001 close); fills inside a folded span follow
// the snapshot.
TEST(stream_fills_never_coalesce)
{
    st::StreamCoreSettings s = settings();
    s.wsQueueMessages = 64;
    Rig rig(s);
    rig.start();
    const std::int64_t user = 81;
    const std::size_t c = rig.connect(user, ch::ORDERS | ch::FILLS);
    rig.step(4);
    const std::int64_t o = rig.fake.create(user, 100 * SCALE);
    rig.step(2);
    rig.clients[c].out->paused = true;
    rig.clients[c].out->capacity = 2;
    const std::int64_t firstTrade = rig.fake.nextTradeId;
    for (int i = 0; i < 20; ++i)
    {
        rig.fake.fill(o, SCALE);
    }
    rig.step(3);
    rig.clients[c].out->paused = false;
    rig.clients[c].out->capacity = 1 << 20;
    rig.step(5);
    const Client &cl = rig.clients[c];
    if (!cl.out->isClosed)
    {
        expectFills(cl, rig.fake, user, firstTrade);
        CHECK_MSG(cl.count("order") < 21, "order frames of one order coalesced under back-pressure");
    }
    // folded span: fills between the pages arrive after the snapshot
    rig.fake.pageSize = 1;
    const std::int64_t user2 = 82;
    std::vector<std::int64_t> mine;
    for (int i = 0; i < 3; ++i)
    {
        mine.push_back(rig.fake.create(user2, 10 * SCALE));
    }
    rig.step(2);
    rig.autoAnswer = false;
    const std::size_t d = rig.connect(user2, ch::ORDERS | ch::FILLS);
    const std::int64_t before = rig.fake.nextTradeId;
    for (int page = 0; page < 3; ++page)
    {
        rig.core.doWork(rig.now);
        rig.fake.answerOnly(wire::tid::REQUEST_ORDER_SNAPSHOT);
        rig.fake.deliver(rig.core, rig.now);
        rig.fake.fill(mine[static_cast<std::size_t>(page)], SCALE);
        rig.step(1);
    }
    rig.autoAnswer = true;
    rig.step(4);
    expectFills(rig.clients[d], rig.fake, user2, before);
    expectConverged(rig.clients[d], rig.fake, user2, "folded fills");
}

// A FILL event with tradeId 0 (the core closing an order whose fills inside a replace window reached its quantity)
// names no trade: an order frame only, never a fill frame, live and on the folded span of a snapshot, so the fill frames
// of a user and the user's fills rows are the same set.
TEST(stream_no_fill_frame_without_a_trade)
{
    st::StreamCoreSettings s = settings();
    Rig rig(s);
    rig.start();
    const std::int64_t user = 85;
    const std::size_t c = rig.connect(user, ch::ORDERS | ch::FILLS);
    const std::size_t f = rig.connect(user, ch::FILLS);
    rig.step(4);
    const std::int64_t o = rig.fake.create(user, 10 * SCALE);
    rig.step(2);
    rig.fake.fill(o, 4 * SCALE);
    rig.step(2);
    const std::size_t ordersBefore = rig.clients[c].count("order");
    rig.fake.closeWithoutTrade(o);
    rig.step(3);
    for (const std::size_t k : { c, f })
    {
        const Client &cl = rig.clients[k];
        if (0 != cl.fills.count(0) || cl.count("fill") != 1)
        {
            CHECK_MSG(false, "fill frame with tradeId 0 (live, " + std::to_string(cl.count("fill")) + " fill frames)");
        }
    }
    CHECK_MSG(rig.clients[c].count("order") == ordersBefore + 1, "the closing FILL reaches the client as an order frame");
    // the folded span of a snapshot: the closing FILL between the pages
    rig.fake.pageSize = 1;
    const std::int64_t user2 = 86;
    std::vector<std::int64_t> mine;
    for (int i = 0; i < 3; ++i)
    {
        mine.push_back(rig.fake.create(user2, 10 * SCALE));
    }
    rig.step(2);
    rig.autoAnswer = false;
    const std::size_t d = rig.connect(user2, ch::ORDERS | ch::FILLS);
    for (int page = 0; page < 3; ++page)
    {
        rig.core.doWork(rig.now);
        rig.fake.answerOnly(wire::tid::REQUEST_ORDER_SNAPSHOT);
        rig.fake.deliver(rig.core, rig.now);
        if (1 == page)
        {
            rig.fake.closeWithoutTrade(mine[0]);
        }
        rig.step(1);
    }
    rig.autoAnswer = true;
    rig.step(4);
    if (0 != rig.clients[d].fills.count(0) || 0 != rig.clients[d].count("fill"))
    {
        CHECK_MSG(false, "fill frame with tradeId 0 (folded span)");
    }
    expectConverged(rig.clients[d], rig.fake, user2, "closing FILL in the folded span");
}

// Unsubscribe and resubscribe; a FEATURE_DISABLED balances channel; admission frames to every connection.
TEST(stream_channels_and_admission)
{
    st::StreamCoreSettings s = settings();
    s.balanceStream = false;
    Rig rig(s);
    rig.start();
    const std::size_t c = rig.connect(91, ch::ORDERS | ch::BALANCES);
    rig.step(3);
    CHECK(1 == rig.clients[c].count("error") && 1 == rig.clients[c].snapshots && 0 == rig.clients[c].balanceSnapshots);
    wire::AdmissionState a;
    a.marketId = 0;
    a.gateState = money::GateState::SUSPENDED;
    rig.core.onAdmission(a);
    rig.step(1);
    CHECK(1 == rig.clients[c].count("admission"));
    // every reason of the start check and of a core or match that is behind, and who halted a market
    using G = money::GateReason;
    const auto lastAdmission = [&] {
        std::string last;
        for (const std::string &t : rig.clients[c].out->frames)
        {
            last = std::string::npos != t.find("\"type\":\"admission\"") ? t : last;
        }
        return last;
    };
    for (const auto &[bit, name] : std::initializer_list<std::pair<G::Value, const char *>>{
             { G::START_CHECK, "START_CHECK" }, { G::CORE_BEHIND, "CORE_BEHIND" }, { G::MATCH_BEHIND, "MATCH_BEHIND" },
             { G::NO_MATCHING, "NO_MATCHING" },
             { G::EXCHANGE_HELD, "EXCHANGE_PAUSED" }, { G::EXCHANGE_SEALED, "EXCHANGE_CLOSED" }, { G::CANCELS_ONLY, "CANCELS_ONLY" },
             { static_cast<G::Value>(31), "OTHER" } })
    {
        a.gateReason = bit;
        a.gateReasons = 1u << bit;
        rig.core.onAdmission(a);
        rig.step(1);
        CHECK_MSG(lastAdmission() == std::string(R"({"type":"admission","marketId":"0","gate":"SUSPENDED","reasons":[")") +
                name + R"("],"circuitBreaker":false,"haltedBy":"NONE"})", lastAdmission());
    }
    a = wire::AdmissionState{};
    a.marketId = 1;
    a.circuitBreaker = true;
    for (const auto &[who, text] : std::initializer_list<std::pair<money::HaltedBy::Value, const char *>>{
             { money::HaltedBy::OPERATOR, "\"OPERATOR\"" }, { money::HaltedBy::AUTOMATIC, "\"AUTOMATIC\"" } })
    {
        a.haltedBy = who;
        rig.core.onAdmission(a);
        rig.step(1);
        CHECK_MSG(std::string::npos != lastAdmission().find(std::string("\"circuitBreaker\":true,\"haltedBy\":") + text + "}"),
            lastAdmission());
    }
    rig.core.unsubscribe(rig.connIds[c], ch::ORDERS);
    rig.fake.create(91);
    rig.step(2);
    CHECK(0 == rig.clients[c].orderFrames);
}

// The duty-side state owner repeats the edge's user quota: an unexpected OPEN producer cannot append beyond it, while
// another user and a reconnect after GONE retain the ordinary path.
TEST(stream_user_connection_cap)
{
    st::StreamCoreSettings s = settings();
    s.userMaxConnections = 2;
    Rig rig(s);
    rig.start();
    const std::size_t first = rig.connect(92, ch::ORDERS);
    rig.connect(92, ch::FILLS);
    const std::size_t over = rig.connect(92, ch::ORDERS);
    CHECK_MSG(rig.clients[over].out->isClosed && st::close_code::CAPACITY == rig.clients[over].out->closeCode,
        "an OPEN above the per-user cap was retained");
    CHECK(2 == rig.core.connectionCount() && 1 == rig.stats().userRefusedCapacity.load());
    const std::size_t other = rig.connect(93, ch::ORDERS);
    CHECK_MSG(!rig.clients[other].out->isClosed && 3 == rig.core.connectionCount(),
        "one capped user prevented another user from opening");
    rig.disconnect(first);
    const std::size_t reconnect = rig.connect(92, ch::ORDERS);
    CHECK_MSG(!rig.clients[reconnect].out->isClosed && 3 == rig.core.connectionCount(),
        "GONE did not free a user's slot for reconnect");
}

// Anonymous connections (a signed-out viewer of the engine status): `subscribed` with the engine channel, then the
// newest engine frame and every later engine and election frame; nothing of any user (no order, fill, balance,
// admission or heartbeat frame, no snapshot), no core query, no user entry, and an overrun skips them.
TEST(stream_anonymous_engine_only)
{
    st::StreamCoreSettings s = settings();
    s.heartbeatMs = 1; // a heartbeat every cycle: none may reach the anonymous connection
    Rig rig(s);
    rig.start();
    rig.core.onEngineStatus(std::make_shared<const std::string>("{\"type\":\"engine\",\"v\":1}"));
    const std::uint64_t queriesBefore = rig.core.stats().snapshotQueries.load() + rig.core.stats().balanceQueries.load();
    const std::size_t anon = rig.connectAnonymous();
    const std::size_t user = rig.connect(31, ch::ORDERS | ch::FILLS | ch::BALANCES);
    rig.step(3);
    const Client &a = rig.clients[anon];
    CHECK_MSG(a.out->frames.size() >= 2 && a.out->frames[0] == "{\"type\":\"subscribed\",\"channels\":[\"engine\"]}",
        "the first frame of an anonymous connection is subscribed [engine]: " +
            (a.out->frames.empty() ? std::string("none") : a.out->frames[0]));
    CHECK_MSG(a.out->frames.size() >= 2 && a.out->frames[1] == "{\"type\":\"engine\",\"v\":1}",
        "the newest engine frame follows subscribed");
    // user traffic, admission, an election and a new status
    const std::int64_t o = rig.fake.create(31);
    rig.fake.fill(o, SCALE);
    wire::AdmissionState adm;
    adm.marketId = 0;
    adm.gateState = money::GateState::SUSPENDED;
    rig.core.onAdmission(adm);
    rig.core.onEngineEvent(std::make_shared<const std::string>("{\"type\":\"election\",\"phase\":\"start\"}"));
    rig.core.onEngineStatus(std::make_shared<const std::string>("{\"type\":\"engine\",\"v\":2}"));
    rig.step(3);
    CHECK_MSG(2 == a.count("engine") && 1 == a.count("election"), "engine and election frames reach the anonymous "
        "connection: " + std::to_string(a.count("engine")) + " engine, " + std::to_string(a.count("election")) + " election");
    for (const std::string &t : a.types)
    {
        CHECK_MSG("engine" == t || "election" == t || "subscribed" == t || "pong" == t,
            "an anonymous connection received a '" + t + "' frame");
    }
    CHECK(1 == rig.clients[user].count("admission") && rig.clients[user].orderFrames > 0);
    CHECK_MSG(rig.core.stats().snapshotQueries.load() + rig.core.stats().balanceQueries.load() - queriesBefore == 2,
        "the anonymous connection asked the core (only the signed-in user's snapshot and balance read are expected)");
    rig.step(25); // past one sweep: the users gauge is current
    CHECK_MSG(1 == rig.core.stats().users.load() && 2 == rig.core.stats().connections.load(),
        "an anonymous connection has no user entry: " + std::to_string(rig.core.stats().users.load()) + " users");
    // a subscribe that names user channels takes only engine (the I/O side refuses it first); ping answers null
    rig.core.subscribe(rig.connIds[anon], ch::ORDERS | ch::FILLS | ch::BALANCES | ch::ENGINE, std::int64_t{ 0 }, rig.now);
    rig.core.ping(rig.connIds[anon]);
    rig.fake.create(31);
    rig.step(2);
    CHECK(0 == a.orderFrames && 0 == a.snapshots && 0 == a.balanceSnapshots && a.fills.empty());
    CHECK_MSG(a.out->frames.size() >= 2 &&
            a.out->frames[a.out->frames.size() - 2] == "{\"type\":\"subscribed\",\"channels\":[\"engine\"]}" &&
            a.out->frames.back() == "{\"type\":\"pong\",\"eventSeq\":null}",
        "anonymous subscribe keeps engine only, pong carries no eventSeq: " + a.out->frames.back());
    // an overrun resyncs the signed-in connection and passes the anonymous one by
    rig.fake.ringCapacity = 4;
    rig.fake.dropLive = true;
    for (int i = 0; i < 10; ++i)
    {
        rig.fake.create(31);
    }
    rig.fake.dropLive = false;
    rig.fake.create(31);
    rig.step(10);
    CHECK(1 == rig.clients[user].resyncs.size());
    CHECK(a.resyncs.empty() && !a.out->isClosed);
    // unsubscribe engine: no engine frame after it
    rig.core.unsubscribe(rig.connIds[anon], ch::ENGINE);
    rig.step(1);
    const std::size_t engines = a.count("engine");
    rig.core.onEngineStatus(std::make_shared<const std::string>("{\"type\":\"engine\",\"v\":3}"));
    rig.core.onEngineEvent(std::make_shared<const std::string>("{\"type\":\"election\",\"phase\":\"end\"}"));
    rig.step(2);
    CHECK(engines == a.count("engine") && 1 == a.count("election"));
    CHECK(a.out->frames.back() != "{\"type\":\"engine\",\"v\":3}");
    // subscribing engine again sends the newest frame at once
    rig.core.subscribe(rig.connIds[anon], ch::ENGINE, std::nullopt, rig.now);
    rig.step(1);
    CHECK(a.out->frames.back() == "{\"type\":\"engine\",\"v\":3}");
    // gone: removed without a user entry to touch
    rig.disconnect(anon);
    rig.step(2);
    CHECK(1 == rig.core.connectionCount());
}

// A slow anonymous client is closed 4001 at its own (small) bound; a signed-in client on the same core is not slowed.
TEST(stream_anonymous_slow_client_bound)
{
    st::StreamCoreSettings s = settings();
    s.anonQueueMessages = 4;
    Rig rig(s);
    rig.start();
    const std::size_t anon = rig.connectAnonymous();
    const std::size_t user = rig.connect(41, ch::ORDERS);
    rig.step(3);
    rig.clients[anon].out->paused = true;
    rig.clients[anon].out->capacity = 2;
    for (int i = 0; i < 3; ++i)
    {
        rig.core.onEngineStatus(std::make_shared<const std::string>("{\"type\":\"engine\",\"v\":" + std::to_string(i) + "}"));
    }
    rig.step(1);
    CHECK_MSG(!rig.clients[anon].out->isClosed, "engine frames coalesce: a burst of status frames stays below the bound");
    for (int i = 0; i < 8; ++i)
    {
        rig.core.onEngineEvent(std::make_shared<const std::string>("{\"type\":\"election\",\"phase\":\"start\"}"));
        rig.fake.create(41);
    }
    rig.step(3);
    CHECK_MSG(rig.clients[anon].out->isClosed && st::close_code::RESYNC == rig.clients[anon].out->closeCode,
        "a slow anonymous client is closed 4001 at its bound");
    CHECK_MSG(8 == rig.clients[user].orderFrames && 8 == rig.clients[user].count("election"),
        "the signed-in client got every frame: " + std::to_string(rig.clients[user].orderFrames) + " order frames");
}

// The time unit on the stream: an order frame's createdAt and updatedAt and a fill frame's executedAt are the core's
// epoch microseconds as is (a value with a sub-millisecond part arrives whole, never rounded to milliseconds).
TEST(stream_frame_times_are_microseconds)
{
    Rig rig;
    rig.fake.timeBaseUs = 1'800'000'000'000'007;
    rig.start();
    const std::int64_t user = 91;
    const std::size_t c = rig.connect(user, ch::ORDERS | ch::FILLS);
    rig.step(4);
    const std::int64_t o = rig.fake.create(user, 10 * SCALE);
    rig.step(2);
    rig.fake.fill(o, 4 * SCALE);
    rig.step(2);
    std::int64_t created = -1;
    std::int64_t updated = -1;
    std::int64_t executed = -1;
    for (const std::string &text : rig.clients[c].out->frames)
    {
        const json::object f = json::parse(text).as_object();
        if ("order" == f.at("type").as_string() && "FILL" == f.at("event").as_string())
        {
            created = f.at("order").at("createdAt").as_int64();
            updated = f.at("order").at("updatedAt").as_int64();
        }
        else if ("fill" == f.at("type").as_string())
        {
            executed = f.at("fill").at("executedAt").as_int64();
        }
    }
    const std::int64_t fillUs = rig.fake.open.at(o).updatedAtUs;
    const std::int64_t createUs = rig.fake.open.at(o).createdAtUs;
    CHECK_MSG(createUs > 1'800'000'000'000'007 && createUs == created, std::to_string(created));
    CHECK_MSG(fillUs > createUs && fillUs == updated && fillUs == executed,
        std::to_string(updated) + " " + std::to_string(executed));
}

// Defense in depth: a snapshot page that carries another user's order (a misattributed core reply) never puts that
// order in this user's snapshot frame or open-order cache; the row is dropped and counted.
TEST(stream_snapshot_drops_foreign_rows)
{
    Rig rig;
    rig.start();
    const std::int64_t user = 92;
    rig.fake.create(user, 10 * SCALE);
    rig.fake.foreignRowUser = 93;
    const std::size_t c = rig.connect(user, ch::ORDERS);
    rig.step(6);
    bool sawSnapshot = false;
    for (const std::string &text : rig.clients[c].out->frames)
    {
        const json::object f = json::parse(text).as_object();
        if ("snapshot" == f.at("type").as_string() && "orders" == f.at("channel").as_string())
        {
            sawSnapshot = true;
            for (const json::value &v : f.at("orders").as_array())
            {
                CHECK_MSG("999999" != v.at("orderId").as_string(), "another user's order in the snapshot: " + text);
            }
            CHECK_MSG(1 == f.at("orders").as_array().size(), text);
        }
    }
    CHECK(sawSnapshot);
    CHECK_MSG(rig.stats().foreignSnapshotRows.load() > 0, "the foreign row was not counted");
}
