// The core session wrapper (CoreSession.h) over the cluster-tools FakeTransport with a scripted core (SessionRig.h):
// the offer table, registered means acked, re-offer after a new leader, ack loss with the same key, the 504 and the
// late reply, the query budget, nothing offered in its deadline cycle, the config cache, the readiness conditions it
// feeds, the exact-version gate in front of the registrar, and the UNREGISTERED_SESSION path.
//
// Each rule has a test-only control build (GW_NC_*, tests/CMakeLists.txt) that switches it off; the case must then fail
// with the text named there. Random reply delays are seeded by GW_SESSION_SEED (default 1) and printed.
#include <algorithm>
#include <chrono>
#include <cinttypes>
#include <cstdio>
#include <cstdlib>
#include <random>
#include <set>
#include <string>
#include <vector>

#include "Check.h"
#include "SessionRig.h"
#include "gateway/common/Readiness.h"

using namespace gwtest::session_rig;
namespace wire = openexchange::gateway::wire;
namespace gw = openexchange::gateway;

namespace {

std::uint64_t seed()
{
    static const std::uint64_t value = [] {
        const char *s = std::getenv("GW_SESSION_SEED");
        const std::uint64_t v = (nullptr == s || '\0' == *s) ? 1 : std::strtoull(s, nullptr, 10);
        std::printf("GW_SESSION_SEED=%" PRIu64 "\n", v);
        return v;
    }();
    return value;
}

const wire::OrderAck *ackOf(const gs::Outcome &o)
{
    return std::get_if<wire::OrderAck>(&o.reply);
}

std::uint64_t submitCreate(Rig &rig, std::int64_t key)
{
    const gs::SubmitResult r = rig.session.submit(gs::Command{ create(key) });
    CHECK(r.accepted);
    return r.ticket;
}

gw::Status statusOf(Rig &rig)
{
    gw::Status s;
    rig.session.fillStatus(s);
    s.driverConnected = true;
    s.publicListenerAccepting = true;
    return s;
}

std::vector<std::string> notReady(Rig &rig, std::int64_t nowNs, gw::GatewayReadyBounds bounds = {})
{
    return gw::failing(gw::gatewayReadyConditions(statusOf(rig), nowNs, bounds));
}

bool contains(const std::vector<std::string> &all, const std::string &one)
{
    return std::find(all.begin(), all.end(), one) != all.end();
}

}

// ---- registered means acked

TEST(session_registered_means_acked)
{
    Rig rig;
    rig.registerAcksToDrop = 1; // the first ack is lost: the registrar re-sends after registerResendMs (300)
    rig.connect(false);
    const std::uint64_t early = submitCreate(rig, 1);
    rig.cycle(100);
    CHECK(1 == rig.frames(80).size());
    CHECK_MSG(rig.frames(50).empty() && 0 == rig.commandsBeforeAck, "command offered before registration ack");
    CHECK(!rig.session.registrar().isRegistered());
    rig.cycle(300); // the re-send, then its ack
    CHECK(2 == rig.frames(80).size());
    CHECK(rig.session.registrar().isRegistered());
    CHECK(1 == rig.frames(50).size());
    CHECK(nullptr != rig.outcomeOf(early) && gs::OutcomeKind::REPLY == rig.outcomeOf(early)->kind);

    // the reset path twice in one run: each new leader clears "registered"; a command submitted before the new ack
    // waits for it, and the first ack of each round is lost again
    for (int round = 0; round < 2; ++round)
    {
        rig.registerAcksToDrop = 1;
        rig.newLeader(round + 1);
        rig.cycle(2);
        const std::uint64_t waiting = submitCreate(rig, 100 + round);
        rig.cycle(100);
        CHECK(!rig.session.registrar().isRegistered());
        CHECK_MSG(0 == rig.commandsBeforeAck, "command offered before registration ack");
        rig.cycle(400);
        CHECK(rig.session.registrar().isRegistered());
        CHECK(nullptr != rig.outcomeOf(waiting) && gs::OutcomeKind::REPLY == rig.outcomeOf(waiting)->kind);
    }
    CHECK_MSG(0 == rig.commandsBeforeAck && 0 == rig.session.counters().commandsOfferedUnregistered,
        "command offered before registration ack");
    CHECK(3 == rig.session.counters().registrations);
}

// ---- offer table

TEST(session_offer_table)
{
    Rig rig;
    rig.connect();
    auto pub = [&] { return &rig.fake.publications.at(static_cast<std::size_t>(rig.fake.publicationTo("10.0.0.1:9302"))); };

    // BACK_PRESSURED and ADMIN_ACTION: nothing sent, offered again next cycle
    for (std::int64_t code : { cl::OFFER_BACK_PRESSURED, cl::OFFER_ADMIN_ACTION })
    {
        const std::size_t before = rig.frames(50).size();
        pub()->scriptedResults.push_back(code);
        const std::uint64_t t = submitCreate(rig, 10 + code);
        rig.cycle(1);
        CHECK(before == rig.frames(50).size());
        CHECK(nullptr == rig.outcomeOf(t));
        rig.cycle(5);
        CHECK(before + 1 == rig.frames(50).size());
        CHECK(nullptr != rig.outcomeOf(t) && gs::OutcomeKind::REPLY == rig.outcomeOf(t)->kind);
    }
    CHECK(2 == rig.session.counters().offerBackPressured);

    // TRANSPORT_ERROR: not retried, INTERNAL, counted
    {
        const std::size_t before = rig.frames(50).size();
        pub()->scriptedResults.push_back(cl::OFFER_TRANSPORT_ERROR);
        const std::uint64_t t = submitCreate(rig, 30);
        rig.cycle(50);
        CHECK(before == rig.frames(50).size());
        CHECK(nullptr != rig.outcomeOf(t) && gs::OutcomeKind::INTERNAL == rig.outcomeOf(t)->kind);
        CHECK(1 == rig.session.counters().transportErrors);
    }

    // NOT_CONNECTED (an election): retried, never failed; the request is offered to the new leader inside its deadline
    {
        pub()->scriptedResults.push_back(cl::OFFER_NOT_CONNECTED);
        const std::uint64_t t = submitCreate(rig, 40);
        rig.cycle(3);
        CHECK_MSG(nullptr == rig.outcomeOf(t), "request failed during election");
        CHECK(1 == rig.session.counters().offerNotConnected);
        rig.cycle(500);
        CHECK_MSG(nullptr == rig.outcomeOf(t), "request failed during election");
        rig.newLeader(1);
        rig.cycle(20);
        const gs::Outcome *o = rig.outcomeOf(t);
        CHECK_MSG(nullptr != o && gs::OutcomeKind::REPLY == o->kind, "request failed during election");
        CHECK(nullptr != o && 1 == o->offers);
    }

    // CLOSED: the publication is gone; the client waits for the next leader, the request is offered there
    {
        auto *p = &rig.fake.publications.at(static_cast<std::size_t>(rig.fake.publicationTo("10.0.0.2:9302")));
        p->scriptedResults.push_back(cl::OFFER_PUBLICATION_CLOSED);
        const std::uint64_t t = submitCreate(rig, 50);
        rig.cycle(3);
        CHECK(nullptr == rig.outcomeOf(t));
        rig.newLeader(2);
        rig.cycle(20);
        CHECK(nullptr != rig.outcomeOf(t) && gs::OutcomeKind::REPLY == rig.outcomeOf(t)->kind);
    }

    // MAX_POSITION_EXCEEDED: the client closes the session; the session reconnects, registers, then offers
    {
        auto *p = &rig.fake.publications.at(static_cast<std::size_t>(rig.fake.publicationTo("10.0.0.3:9302")));
        p->scriptedResults.push_back(cl::OFFER_MAX_POSITION_EXCEEDED);
        const std::uint64_t t = submitCreate(rig, 60);
        rig.cycle(3);
        CHECK(cl::ClientState::CLOSED == rig.client.state());
        CHECK(nullptr == rig.outcomeOf(t));
        rig.cycle(150);
        rig.sessionId++;
        rig.image++;
        rig.fake.pushSessionEvent(rig.fake.lastConnectCorrelation(), rig.sessionId, rig.term, rig.leader,
            cc::EventCode::OK, "", rig.image);
        rig.cycle(20);
        CHECK(2 == rig.client.sessionEpoch());
        CHECK(nullptr != rig.outcomeOf(t) && gs::OutcomeKind::REPLY == rig.outcomeOf(t)->kind);
        CHECK(1 == rig.session.counters().reconnects);
    }
    CHECK(0 == rig.session.counters().lateReplies);
}

// ---- re-offer on a new leader

TEST(session_reoffers_after_a_new_leader)
{
    std::mt19937_64 random(seed());
    for (int variant = 0; variant < 2; ++variant) // 0: the new leader at once; 1: seconds later
    {
        Rig rig;
        rig.replyDelay = [&] { return 1 + static_cast<int>(random() % 5); };
        rig.connect();
        rig.muted = true; // the old leader takes the commands and dies before it answers
        const int K = 6;
        std::vector<std::uint64_t> tickets;
        for (int i = 0; i < K; ++i)
        {
            tickets.push_back(submitCreate(rig, 200 + i));
        }
        rig.cycle(3);
        const std::vector<std::int64_t> firstOrder = rig.createCorrelations;
        CHECK(K == static_cast<int>(firstOrder.size()));
        rig.dropHeld();
        rig.orders.clear(); // the old leader's work was lost with it (not in the log the new leader holds)
        rig.muted = false;
        if (1 == variant)
        {
            rig.cycle(3000);
        }
        rig.newLeader(2);
        rig.cycle(40);
        for (int i = 0; i < K; ++i)
        {
            const gs::Outcome *o = rig.outcomeOf(tickets[static_cast<std::size_t>(i)]);
            CHECK_MSG(nullptr != o && gs::OutcomeKind::REPLY == o->kind,
                "request " + std::to_string(i) + " unanswered after election");
            CHECK(nullptr == o || 2 == o->offers);
        }
        // offered again in the original order with the same correlation ids
        const std::vector<std::int64_t> all = rig.createCorrelations;
        CHECK(2 * K == static_cast<int>(all.size()));
        CHECK(std::vector<std::int64_t>(all.begin() + K, all.end()) == firstOrder);
        CHECK(K == static_cast<int>(rig.orders.size())); // one order per key
        CHECK(K == static_cast<int>(rig.outcomes.size())); // each answered once
        CHECK(K == static_cast<int>(rig.session.counters().reoffers));
    }
}

// Requests in flight when the leader changes and ones submitted after it are offered in one submission order.
TEST(session_reoffer_keeps_the_submission_order)
{
    Rig rig;
    rig.connect();
    rig.muted = true;
    for (int i = 0; i < 3; ++i)
    {
        submitCreate(rig, 700 + i);
    }
    rig.cycle(3);
    const std::vector<std::int64_t> first = rig.createCorrelations;
    CHECK(3 == first.size() && 3 == rig.session.inFlight());
    rig.dropHeld();
    rig.orders.clear();
    rig.muted = false;
    rig.newLeader(2);
    rig.cycle(1); // not registered in the new term yet
    for (int i = 3; i < 6; ++i)
    {
        submitCreate(rig, 700 + i);
    }
    rig.cycle(40);
    const std::vector<std::int64_t> &all = rig.createCorrelations;
    CHECK_MSG(9 == all.size() && std::is_sorted(all.begin() + 3, all.end()) &&
        std::equal(first.begin(), first.end(), all.begin() + 3), "requests offered out of order after an election");
    CHECK(6 == rig.outcomes.size() && 0 == rig.session.held() && 0 == rig.session.inFlight());
}

// A duty cycle does not walk the requests in flight: its time with thousands of them is that of an idle cycle.
TEST(session_cycle_does_not_grow_with_the_requests_in_flight)
{
    gs::SessionSettings settings = sessionSettings();
    settings.maxInflight = 8192;
    settings.requestTimeoutMs = 60'000;
    Rig rig(settings);
    rig.connect();
    const auto cycleUs = [&rig] {
        std::vector<double> took;
        for (int i = 0; i < 501; ++i)
        {
            const auto from = std::chrono::steady_clock::now();
            rig.session.doWork(true);
            took.push_back(std::chrono::duration<double, std::micro>(std::chrono::steady_clock::now() - from).count());
        }
        std::nth_element(took.begin(), took.begin() + 250, took.end());
        return took[250];
    };
    const double idle = cycleUs();
    rig.muted = true;
    for (int i = 0; i < 8000; ++i)
    {
        submitCreate(rig, 10'000 + i);
        if (0 == i % 50)
        {
            rig.cycle(1);
        }
    }
    rig.cycle(20);
    CHECK(8000 == rig.session.inFlight());
    const double loaded = cycleUs();
    std::printf("duty cycle: median %.3f us idle, %.3f us with 8000 requests in flight\n", idle, loaded);
    CHECK_MSG(loaded < idle + 5, "a duty cycle walks the requests in flight: " + std::to_string(loaded) + " us, idle " +
        std::to_string(idle) + " us");
}

// ---- ack loss, same key

TEST(session_ack_loss_same_key)
{
    std::mt19937_64 random(seed() + 1);
    for (int run = 0; run < 20; ++run)
    {
        Rig rig;
        rig.connect();
        rig.dropCreateAcks = true; // the core applies the create; the ack is lost with the session
        const std::uint64_t t = submitCreate(rig, 300);
        rig.cycle(1 + static_cast<int>(random() % 8)); // the kill comes 1..8 duty cycles after the offer
        CHECK(1 == rig.orders.size());
        rig.dropCreateAcks = false;
        rig.sessionClosedByCluster();
        rig.cycle(30);
        const gs::Outcome *o = rig.outcomeOf(t);
        CHECK(nullptr != o && gs::OutcomeKind::REPLY == o->kind);
        const wire::OrderAck *ack = nullptr == o ? nullptr : ackOf(*o);
        CHECK(nullptr != ack && ack->duplicate && ack->orderId == rig.orders.begin()->second.orderId);
        CHECK_MSG(1 == rig.orders.size(), "second order for one Idempotency-Key");
        CHECK(nullptr == o || 2 == o->offers);
    }
}

// ---- a re-offer the transport refuses

// The core applied the create and its ack was lost with the session. The transport refuses the frame when it is offered
// again on the new one: nothing was sent then, but the first offer was, so the outcome is unknown and never INTERNAL.
TEST(session_transport_error_on_a_reoffer_is_unknown)
{
    Rig rig;
    rig.connect();
    rig.dropCreateAcks = true;
    const std::uint64_t t = submitCreate(rig, 350);
    rig.cycle(5);
    CHECK(1 == rig.orders.size() && nullptr == rig.outcomeOf(t));
    rig.dropCreateAcks = false;
    rig.registerAcksToDrop = 1; // the new session registers with the second RegisterSession: time to script the refusal
    rig.sessionClosedByCluster();
    CHECK(nullptr == rig.outcomeOf(t) && 1 == rig.frames(50).size());
    bool scripted = false;
    for (int i = 0; i < 1000 && nullptr == rig.outcomeOf(t); ++i)
    {
        if (!scripted && 3 == rig.frames(80).size()) // the RegisterSession went out again: the next frame is the create
        {
            rig.fake.publications.at(static_cast<std::size_t>(rig.fake.publicationTo("10.0.0.1:9302")))
                .scriptedResults.push_back(cl::OFFER_TRANSPORT_ERROR);
            scripted = true;
        }
        rig.cycle(1);
    }
    const gs::Outcome *o = rig.outcomeOf(t);
    CHECK(scripted && 1 == rig.session.counters().transportErrors);
    CHECK_MSG(nullptr != o && gs::OutcomeKind::OUTCOME_UNKNOWN == o->kind, "applied create told as failed");
    CHECK(1 == rig.orders.size() && 1 == rig.frames(50).size());
    // the repeat with the same key gets the first decision
    const std::uint64_t again = submitCreate(rig, 350);
    rig.cycle(10);
    const gs::Outcome *r = rig.outcomeOf(again);
    const wire::OrderAck *ack = nullptr == r ? nullptr : ackOf(*r);
    CHECK(nullptr != ack && ack->duplicate && ack->orderId == rig.orders.begin()->second.orderId);
    CHECK(1 == rig.orders.size());
}

// ---- 504 honesty and the late reply

TEST(session_504_and_the_late_reply)
{
    gs::SessionSettings settings = sessionSettings();
    settings.requestTimeoutMs = 400;
    Rig rig(settings);
    rig.connect();
    CHECK(60'000 == rig.session.config().idempotencyWindowMs()); // what the 504 body names, from CoreConfigReport
    CHECK(900'000 == rig.session.config().moneyIdempotencyWindowMs()); // and for a deposit or a withdrawal

    rig.muted = true; // the egress is muted: the core applies, the answer does not come back in time
    const std::uint64_t first = submitCreate(rig, 400);
    rig.cycle(450);
    const gs::Outcome *o = rig.outcomeOf(first);
    CHECK(nullptr != o && gs::OutcomeKind::OUTCOME_UNKNOWN == o->kind);
    CHECK(1 == rig.session.counters().outcomeUnknown);
    CHECK(1 == rig.session.timeoutStreak());

    // the client retries with the same key; the first attempt's reply arrives while the retry is in flight
    const std::uint64_t retry = submitCreate(rig, 400);
    rig.cycle(2); // the retry is offered (its reply is held too)
    rig.releaseHeld();
    rig.muted = false;
    rig.cycle(10);
    const gs::Outcome *r = rig.outcomeOf(retry);
    CHECK(nullptr != r && gs::OutcomeKind::REPLY == r->kind);
    const wire::OrderAck *ack = nullptr == r ? nullptr : ackOf(*r);
    CHECK_MSG(nullptr != ack && ack->correlationId == r->correlationId, "reply delivered to the wrong request");
    CHECK(nullptr != ack && ack->duplicate);
    CHECK_MSG(1 == rig.session.counters().lateReplies, "reply delivered to the wrong request");
    CHECK(1 == rig.orders.size());
    CHECK(0 == rig.session.timeoutStreak()); // one reply clears the streak

    // a request never offered (no registered session) ends 503 CORE_UNAVAILABLE, never 504
    rig.registerAcksToDrop = 100;
    rig.newLeader(1);
    rig.cycle(2);
    const std::uint64_t unsent = submitCreate(rig, 401);
    rig.cycle(450);
    CHECK(nullptr != rig.outcomeOf(unsent) && gs::OutcomeKind::CORE_UNAVAILABLE == rig.outcomeOf(unsent)->kind);
    CHECK(0 == rig.session.timeoutStreak());
}

// ---- snapshot attribution

// RequestOrderSnapshot A (user 1) times out; B (user 2) is offered; A's late 106 frames arrive while B is in flight,
// then B's. Every 106 and its End belong to the request their correlation id names: A's are dropped and counted, B's
// reply holds user 2's order only (one user's open orders never reach another user's snapshot).
TEST(session_late_snapshot_batch_never_reaches_another_query)
{
    gs::SessionSettings settings = sessionSettings();
    settings.requestTimeoutMs = 400;
    Rig rig(settings);
    rig.connect();
    const std::uint64_t lateBefore = rig.session.counters().lateReplies;
    rig.muted = true;
    const gs::SubmitResult a = rig.session.submit(gs::Command{ wire::RequestOrderSnapshot{ 0, 1, 0 } });
    CHECK(a.accepted);
    rig.cycle(450);
    CHECK(nullptr != rig.outcomeOf(a.ticket) && gs::OutcomeKind::OUTCOME_UNKNOWN == rig.outcomeOf(a.ticket)->kind);
    const gs::SubmitResult b = rig.session.submit(gs::Command{ wire::RequestOrderSnapshot{ 0, 2, 0 } });
    CHECK(b.accepted);
    rig.cycle(2); // B is offered; its reply is held behind A's
    rig.releaseHeld();
    rig.muted = false;
    rig.cycle(10);
    const gs::Outcome *o = rig.outcomeOf(b.ticket);
    CHECK(nullptr != o && gs::OutcomeKind::REPLY == o->kind);
    const auto *page = nullptr == o ? nullptr : std::get_if<gs::SnapshotReply>(&o->reply);
    CHECK(nullptr != page);
    if (nullptr != page)
    {
        CHECK_MSG(1 == page->entries.size(), "B's snapshot holds " + std::to_string(page->entries.size()) + " rows");
        for (const wire::OrderSnapshotEntry &e : page->entries)
        {
            CHECK_MSG(2 == e.userId && 7002 == e.orderId,
                "user " + std::to_string(e.userId) + "'s order " + std::to_string(e.orderId) + " in user 2's snapshot");
        }
    }
    CHECK_MSG(rig.session.counters().lateReplies - lateBefore == 2,
        "late frames counted: " + std::to_string(rig.session.counters().lateReplies - lateBefore)); // A's 106 and End
}

// After a leader change the session registers again and requeues the snapshot query A offered in the old term. Until A
// is offered again (here it waits for a query token), the old term's batch and End that arrive late are not its reply:
// dropped and counted. The re-offer in the new term gets the new term's rows only (no old row appended, none doubled).
TEST(session_requeued_snapshot_drops_frames_of_the_old_term)
{
    gs::SessionSettings settings = sessionSettings();
    settings.requestTimeoutMs = 10'000;
    settings.queryRateCount = 1;
    settings.queryRatePeriodMs = 2000;
    settings.queryBurst = 2; // the config read and A take both tokens; the requeued A waits about 2 s for the next
    Rig rig(settings);
    rig.connect();
    rig.muted = true;
    const gs::SubmitResult a = rig.session.submit(gs::Command{ wire::RequestOrderSnapshot{ 0, 1, 0 } });
    CHECK(a.accepted);
    rig.cycle(2); // A is offered in the old term; its reply (order 7001) is held
    const std::int64_t oldTerm = rig.term;
    const std::uint64_t staleBefore = rig.session.counters().staleTermFrames;
    const std::uint64_t reoffersBefore = rig.session.counters().reoffers;
    const std::uint64_t requeuedBefore = rig.session.counters().requeuedAfterRegistration;
    rig.muted = false;
    rig.newLeader(1);
    rig.cycle(20); // registered again: A is requeued and waits for a query token
    CHECK_MSG(nullptr == rig.outcomeOf(a.ticket), "A ended before its re-offer");
    // the window under test: A requeued and not offered again yet
    CHECK_MSG(1 == rig.session.counters().requeuedAfterRegistration - requeuedBefore, "A was not requeued");
    CHECK_MSG(reoffersBefore == rig.session.counters().reoffers, "A was offered again before the old frames arrived");
    rig.releaseHeldAtTerm(oldTerm); // the old term's batch and End, late
    rig.cycle(3);
    CHECK_MSG(nullptr == rig.outcomeOf(a.ticket), "the old term's End completed the requeued A");
    CHECK_MSG(rig.session.counters().staleTermFrames - staleBefore == 2,
        "stale frames counted: " + std::to_string(rig.session.counters().staleTermFrames - staleBefore));
    rig.snapshotOrderBase = 8000; // the new term's answer: order 8001
    rig.cycle(2500);
    const gs::Outcome *o = rig.outcomeOf(a.ticket);
    CHECK(nullptr != o && gs::OutcomeKind::REPLY == o->kind && 2 == o->offers);
    const auto *page = nullptr == o ? nullptr : std::get_if<gs::SnapshotReply>(&o->reply);
    CHECK(nullptr != page);
    if (nullptr != page)
    {
        CHECK_MSG(1 == page->entries.size() && 8001 == page->entries[0].orderId,
            std::to_string(page->entries.size()) + " rows, first " +
                (page->entries.empty() ? std::string("none") : std::to_string(page->entries[0].orderId)));
    }
}

// A snapshot whose End counts other rows than the batches delivered for that request is never served mixed or
// truncated: the request fails (INTERNAL) and is counted.
TEST(session_snapshot_entry_count_mismatch_fails)
{
    Rig rig;
    rig.connect();
    rig.snapshotEndCount = 2; // one row delivered, the End says two
    const gs::SubmitResult a = rig.session.submit(gs::Command{ wire::RequestOrderSnapshot{ 0, 1, 0 } });
    CHECK(a.accepted);
    rig.cycle(10);
    const gs::Outcome *o = rig.outcomeOf(a.ticket);
    CHECK_MSG(nullptr != o && gs::OutcomeKind::INTERNAL == o->kind,
        nullptr == o ? std::string("no outcome") : std::string(gs::nameOf(o->kind)));
    CHECK(1 == rig.session.counters().snapshotCountMismatch);
    rig.snapshotEndCount = -1; // the counts agree: served
    const gs::SubmitResult b = rig.session.submit(gs::Command{ wire::RequestOrderSnapshot{ 0, 1, 0 } });
    rig.cycle(10);
    CHECK(nullptr != rig.outcomeOf(b.ticket) && gs::OutcomeKind::REPLY == rig.outcomeOf(b.ticket)->kind);
    CHECK(1 == rig.session.counters().snapshotCountMismatch);
}

// A 106 stamped with another leadership term than the one its query was offered in is dropped; the query's own reply
// still completes it.
TEST(session_snapshot_batch_of_another_term_dropped)
{
    Rig rig;
    rig.connect();
    rig.muted = true;
    const gs::SubmitResult a = rig.session.submit(gs::Command{ wire::RequestOrderSnapshot{ 0, 1, 0 } });
    rig.cycle(2);
    const std::uint64_t staleBefore = rig.session.counters().staleTermFrames;
    // a batch for A's correlation id, stamped with an earlier term
    rig.dropHeld();
    rig.muted = false;
    rig.pushNowAtTerm(rig.snapshotBatch(rig.lastQueryCorrelation, 1, 9001), rig.term - 1);
    rig.cycle(2);
    CHECK(1 == rig.session.counters().staleTermFrames - staleBefore);
    rig.pushNow(rig.snapshotBatch(rig.lastQueryCorrelation, 1, 7001));
    rig.pushNow(rig.snapshotEnd(rig.lastQueryCorrelation, 1));
    rig.cycle(3);
    const gs::Outcome *o = rig.outcomeOf(a.ticket);
    const auto *page = nullptr == o ? nullptr : std::get_if<gs::SnapshotReply>(&o->reply);
    CHECK(nullptr != page && 1 == page->entries.size() && 7001 == page->entries[0].orderId);
}

// A 106 or 107 whose correlation id names a request that is not a snapshot query (a balance read in flight) is dropped
// and counted as late; that request's own reply still completes it.
TEST(session_snapshot_batch_naming_another_request_dropped)
{
    Rig rig;
    rig.connect();
    rig.muted = true;
    const gs::SubmitResult q = rig.session.submit(gs::Command{ wire::RequestUserBalances{ 0, 1001 } });
    CHECK(q.accepted);
    rig.cycle(2);
    const std::uint64_t lateBefore = rig.session.counters().lateReplies;
    rig.pushNow(rig.snapshotBatch(rig.lastQueryCorrelation, 1001, 7001));
    rig.pushNow(rig.snapshotEnd(rig.lastQueryCorrelation, 0)); // an End naming the balance read: not its answer either
    rig.cycle(2);
    CHECK(2 == rig.session.counters().lateReplies - lateBefore);
    CHECK_MSG(nullptr == rig.outcomeOf(q.ticket), "a snapshot End completed the balance read");
    rig.releaseHeld();
    rig.muted = false;
    rig.cycle(3);
    const gs::Outcome *o = rig.outcomeOf(q.ticket);
    CHECK(nullptr != o && gs::OutcomeKind::REPLY == o->kind && nullptr != std::get_if<gs::BalancesReply>(&o->reply));
}

// ---- query budget

TEST(session_query_budget)
{
    gs::SessionSettings settings = sessionSettings();
    settings.queryRateCount = 10;
    settings.queryRatePeriodMs = 1000;
    settings.queryBurst = 5;
    settings.requestTimeoutMs = 10'000;
    Rig rig(settings);
    rig.connect(); // the config read took one token
    const std::size_t before = rig.queryTimesNs.size();
    const std::int64_t start = rig.fake.now;
    for (int i = 0; i < 200; ++i)
    {
        CHECK(rig.session.submit(gs::Command{ wire::RequestUserBalances{ 0, 1001 } }).accepted);
    }
    rig.cycle(5);
    // a command is never held behind waiting queries
    const std::uint64_t command = submitCreate(rig, 500);
    rig.cycle(3);
    CHECK(nullptr != rig.outcomeOf(command) && gs::OutcomeKind::REPLY == rig.outcomeOf(command)->kind);
    rig.cycle(10'100);
    const std::size_t seen = rig.queryTimesNs.size() - before;
    const double seconds = static_cast<double>(rig.fake.now - start) / 1e9;
    const double rate = static_cast<double>(seen) / seconds;
    std::printf("query budget: %zu queries reached the core in %.2f s (%.2f/s, bound %.1f/s)\n", seen, seconds, rate,
        10 * 1.2);
    CHECK_MSG(rate <= 10 * 1.2, "query rate above the bound");
    const std::size_t overloaded = rig.countOutcomes(gs::OutcomeKind::OVERLOADED);
    CHECK(overloaded > 0 && overloaded + seen == 200);
    CHECK(rig.session.counters().budgetWaitNs > 0);
    // every OVERLOADED query was never offered
    for (const gs::Outcome &o : rig.outcomes)
    {
        if (gs::OutcomeKind::OVERLOADED == o.kind)
        {
            CHECK(0 == o.offers && o.budgetWaitNs > 0);
        }
    }
}

// A query that gets its token in the cycle its deadline arrives is not offered: it ends OVERLOADED, never offered,
// instead of OUTCOME_UNKNOWN with a query sent to the core that no one waits for. The clock jumps past every deadline
// in one cycle, so the bucket is full again in the cycle the waiting queries expire.
TEST(session_query_past_its_deadline_is_never_offered)
{
    gs::SessionSettings settings = sessionSettings();
    settings.queryRateCount = 10;
    settings.queryRatePeriodMs = 1000;
    settings.queryBurst = 5;
    settings.requestTimeoutMs = 1'000;
    Rig rig(settings);
    rig.connect();
    std::vector<std::uint64_t> tickets;
    for (int i = 0; i < 20; ++i)
    {
        const gs::SubmitResult r = rig.session.submit(gs::Command{ wire::RequestUserBalances{ 0, 1001 } });
        CHECK(r.accepted);
        tickets.push_back(r.ticket);
    }
    rig.cycle(20); // the burst is offered and answered; the rest wait for the budget
    const std::size_t before = rig.queryTimesNs.size();
    rig.fake.now += 2'000 * MS;
    rig.cycle(1);
    CHECK_MSG(rig.queryTimesNs.size() == before, "a query past its deadline reached the core");
    std::size_t overloaded = 0;
    for (const std::uint64_t t : tickets)
    {
        const gs::Outcome *o = rig.outcomeOf(t);
        CHECK(nullptr != o);
        if (nullptr == o)
        {
            continue;
        }
        CHECK_MSG(gs::OutcomeKind::OUTCOME_UNKNOWN != o->kind, "a query offered at its deadline");
        if (gs::OutcomeKind::OVERLOADED == o->kind)
        {
            overloaded++;
            CHECK(0 == o->offers);
        }
    }
    CHECK(overloaded > 0);
    CHECK(0 == rig.session.counters().outcomeUnknown);
}

// ---- the deadline cycle: nothing is offered in it (the rig ticks 1 ms a cycle; a request submitted between cycles
// meets its deadline in cycle requestTimeoutMs). Each scenario makes the request offerable exactly in its deadline
// cycle, and one cycle before as the counter-check that the scenario reaches the boundary.

namespace {

struct DeadlineRun
{
    std::vector<std::int64_t> offerCycles; // the cycle (after the submit) of each frame the core saw
    std::int64_t endCycle = -1;
    gs::Outcome outcome;
    bool ended = false;
};

// runs `total` cycles after a submit; `before(k)` runs ahead of cycle k
template<typename Hook>
DeadlineRun runAround(Rig &rig, std::uint64_t ticket, std::uint16_t templateId, int total, Hook before)
{
    DeadlineRun run;
    const std::size_t framesBefore = rig.frames(templateId).size();
    for (int k = 1; k <= total; ++k)
    {
        before(k);
        rig.cycle(1);
        while (rig.frames(templateId).size() - framesBefore > run.offerCycles.size())
        {
            run.offerCycles.push_back(k);
        }
        if (!run.ended && nullptr != rig.outcomeOf(ticket))
        {
            run.ended = true;
            run.endCycle = k;
            run.outcome = *rig.outcomeOf(ticket);
        }
    }
    return run;
}

// the deadline-cycle rule: no frame in or after cycle `deadline`, the request ended by then, offers as the core saw
void checkDeadlineCycle(const DeadlineRun &run, int deadline, const std::string &what)
{
    for (const std::int64_t c : run.offerCycles)
    {
        CHECK_MSG(c < deadline, "offered in its deadline cycle: " + what + " (cycle " + std::to_string(c) + ")");
    }
    CHECK_MSG(run.ended && run.endCycle <= deadline, "not ended in its deadline cycle: " + what);
    CHECK_MSG(!run.ended || run.outcome.offers == run.offerCycles.size(), "offers differ from the frames: " + what);
}

void ackRegistration(Rig &rig)
{
    rig.pushNow(rig.adminAck(rig.session.registrar().correlationId(), money::AdminResult::ACCEPTED));
}

} // namespace

TEST(session_nothing_offered_in_its_deadline_cycle)
{
    const int T = 400;

    // a query waiting for its token: the timeout is swept so that the token comes before, in and after the deadline
    // cycle (one token a second, the config read takes the burst of one)
    int offered = 0;
    int overloaded = 0;
    for (int timeout = 960; timeout <= 1040; ++timeout)
    {
        gs::SessionSettings settings = sessionSettings();
        settings.queryRateCount = 1;
        settings.queryRatePeriodMs = 1000;
        settings.queryBurst = 1;
        settings.requestTimeoutMs = timeout;
        Rig rig(settings);
        rig.connect();
        const gs::SubmitResult r = rig.session.submit(gs::Command{ wire::RequestUserBalances{ 0, 1001 } });
        CHECK(r.accepted);
        const DeadlineRun run = runAround(rig, r.ticket, 55, timeout + 20, [](int) {});
        checkDeadlineCycle(run, timeout, "a query that waited for its token, timeout " + std::to_string(timeout));
        if (run.ended && run.offerCycles.empty())
        {
            CHECK_MSG(gs::OutcomeKind::OVERLOADED == run.outcome.kind && run.endCycle == timeout,
                std::string("a query never offered ended ") + gs::nameOf(run.outcome.kind));
            overloaded++;
        }
        else if (run.ended)
        {
            offered++;
        }
    }
    CHECK_MSG(offered > 0 && overloaded > 0, "the token sweep did not cross the deadline cycle");

    // a command never offered (no registered session); the registration ack lands in cycle k
    for (int k = T - 1; k <= T; ++k)
    {
        gs::SessionSettings settings = sessionSettings();
        settings.requestTimeoutMs = T;
        Rig rig(settings);
        rig.connect();
        rig.answerRegistrations = false;
        rig.newLeader(1);
        rig.cycle(2);
        CHECK(!rig.session.registrar().isRegistered());
        const std::uint64_t t = submitCreate(rig, 900 + k);
        const DeadlineRun run = runAround(rig, t, 50, T + 20, [&](int c) {
            if (c == k)
            {
                ackRegistration(rig);
            }
        });
        const std::string what = "a never-offered create registered in cycle " + std::to_string(k);
        checkDeadlineCycle(run, T, what);
        if (k < T)
        {
            CHECK_MSG(1 == run.offerCycles.size() && k == run.offerCycles[0], "not offered in its registration cycle: " + what);
        }
        else
        {
            CHECK_MSG(run.ended && gs::OutcomeKind::CORE_UNAVAILABLE == run.outcome.kind, "not CORE_UNAVAILABLE: " + what);
        }
    }

    // a command offered once to the old leader, unanswered, requeued by a new leader whose registration ack lands in
    // cycle k
    for (int k = T - 1; k <= T; ++k)
    {
        gs::SessionSettings settings = sessionSettings();
        settings.requestTimeoutMs = T;
        Rig rig(settings);
        rig.connect();
        rig.muted = true;
        const std::uint64_t t = submitCreate(rig, 950 + k);
        const DeadlineRun run = runAround(rig, t, 50, T + 20, [&](int c) {
            if (3 == c)
            {
                rig.dropHeld();
                rig.muted = false;
                rig.answerRegistrations = false;
                rig.newLeader(1);
            }
            if (c == k)
            {
                ackRegistration(rig);
            }
        });
        const std::string what = "a create requeued by a new leader, registered in cycle " + std::to_string(k);
        checkDeadlineCycle(run, T, what);
        CHECK_MSG(!run.offerCycles.empty() && 1 == run.offerCycles[0], "the first offer was not in cycle 1: " + what);
        if (k < T)
        {
            CHECK_MSG(2 == run.offerCycles.size() && k == run.offerCycles[1], "not offered again in its registration cycle: " + what);
        }
        else
        {
            CHECK_MSG(run.ended && gs::OutcomeKind::OUTCOME_UNKNOWN == run.outcome.kind && 1 == run.outcome.offers,
                "not OUTCOME_UNKNOWN with its one offer: " + what);
        }
    }
}

// ---- config cache

TEST(session_config_cache)
{
    Rig rig;
    rig.globalGate = money::GateState::SUSPENDED;
    rig.connect();
    CHECK(1 == rig.frames(56).size());
    const gs::CoreConfig &c = rig.session.config();
    CHECK(c.loaded() && 3 == c.head.configVersion && 1 == c.markets.size() && 2 == c.assets.size());
    CHECK(!c.gateOpen());
    CHECK(rig.session.configSnapshot()->loaded());

    // AdmissionState moves the gate between reads; an older one is ignored
    rig.push(rig.admission(0, money::GateState::OPEN, 1100));
    rig.cycle(3);
    CHECK(rig.session.config().gateOpen());
    rig.push(rig.admission(0, money::GateState::SUSPENDED, 1050));
    rig.cycle(3);
    CHECK(rig.session.config().gateOpen());
    rig.push(rig.admission(1, money::GateState::SUSPENDED, 1200));
    rig.cycle(3);
    CHECK(money::GateState::SUSPENDED == rig.session.config().marketGate(1)->state);

    // ConfigApplied newer than the report: read again (twice in one run); not newer: no read. /health names the version
    // served, and the session stays the one it was: no reconnect, no new registration
    gw::Status before;
    rig.session.fillStatus(before);
    CHECK(before.configLoaded && 3 == before.configVersion && before.configLogPosition >= 0);
    for (int round = 0; round < 2; ++round)
    {
        rig.configVersion = 4 + static_cast<std::uint32_t>(round);
        rig.logPosition = 2000 + 1000 * round;
        rig.globalGate = money::GateState::OPEN;
        rig.push(rig.configApplied(rig.logPosition - 10));
        rig.cycle(5);
        CHECK(static_cast<std::size_t>(2 + round) == rig.frames(56).size());
        CHECK(rig.session.config().head.configVersion == rig.configVersion);
        gw::Status s;
        rig.session.fillStatus(s);
        CHECK(s.configVersion == rig.configVersion && s.configLogPosition == rig.logPosition);
        CHECK(s.connected && s.registered && before.sessionEpoch == s.sessionEpoch &&
            before.registrations == s.registrations);
    }
    rig.push(rig.configApplied(100));
    rig.cycle(5);
    CHECK(3 == rig.frames(56).size());
    // the market gate moved at 1200 is older than the last report (3000): the report's state holds
    CHECK(money::GateState::OPEN == rig.session.config().marketGate(1)->state);

    // a report with no recorded CoreConfig is not "loaded"
    Rig fresh;
    fresh.configVersion = 0;
    fresh.connect();
    CHECK(fresh.session.config().reported && !fresh.session.config().loaded());
}

// An AdmissionState for a market this view does not hold yet (it arrives before the first report) is kept and applied
// when the report comes, if it is newer than the report; an older one is not.
TEST(session_admission_before_the_report)
{
    for (const bool newer : { true, false })
    {
        Rig rig;
        rig.muted = true; // the config report is held
        rig.connect();
        CHECK(!rig.session.config().reported);
        const std::int64_t at = newer ? rig.logPosition + 500 : rig.logPosition - 100;
        rig.fake.pushAppMessage(rig.sessionId, rig.admission(1, money::GateState::SUSPENDED, at), rig.image, rig.term);
        rig.cycle(3);
        rig.muted = false;
        rig.releaseHeld();
        rig.cycle(5);
        const gs::GateView *gate = rig.session.config().marketGate(1);
        CHECK(rig.session.config().loaded() && nullptr != gate);
        if (newer)
        {
            CHECK_MSG(nullptr != gate && money::GateState::SUSPENDED == gate->state && at == gate->logPosition,
                "admission before the report lost");
        }
        else
        {
            CHECK_MSG(nullptr != gate && money::GateState::OPEN == gate->state,
                "admission older than the report applied");
        }
    }
}

// ---- storage starvation after start

// Every connect attempt refused for storage space: not ready (storage_space) while it lasts, exit 70 once it lasted the
// runtime's bound. A failure for another reason, or a successful connect, ends the episode.
TEST(session_storage_starvation_exits_70)
{
    const char *starved = "insufficient usable storage for new log of length=4194304";
    const std::int64_t bound = 30'000; // cycles = ms: cluster_tools::runtime::STORAGE_STARVED_EXIT_NS

    // continuous: not ready at once, 70 at the bound and not before
    {
        Rig rig;
        rig.fake.subscriptionStatus = cl::Registration::FAILED;
        rig.fake.error = starved;
        CHECK(rig.session.start());
        rig.cycle(500);
        CHECK_MSG(contains(notReady(rig, rig.fake.now), "storage_space"), "storage starvation not read as not ready");
        rig.cycle(static_cast<int>(bound - 1000));
        CHECK(0 == rig.session.exitCode());
        rig.cycle(2000);
        CHECK_MSG(70 == rig.session.exitCode(), "storage starvation retried forever");
    }

    // interrupted by a failure of another reason, then by a successful connect: never 70
    {
        Rig rig;
        rig.fake.subscriptionStatus = cl::Registration::FAILED;
        rig.fake.error = starved;
        CHECK(rig.session.start());
        rig.cycle(static_cast<int>(bound * 2 / 3));
        CHECK(contains(notReady(rig, rig.fake.now), "storage_space"));
        rig.fake.error = "refused for another reason";
        rig.cycle(2000);
        CHECK(!contains(notReady(rig, rig.fake.now), "storage_space"));
        rig.fake.error = starved;
        rig.cycle(static_cast<int>(bound * 2 / 3));
        CHECK(0 == rig.session.exitCode() && contains(notReady(rig, rig.fake.now), "storage_space"));
        rig.fake.subscriptionStatus = cl::Registration::READY;
        for (int i = 0; i < 200 && !rig.client.isConnected(); ++i) // answer whichever attempt is waiting for its answer
        {
            rig.cycle(20);
            rig.fake.pushSessionEvent(rig.fake.lastConnectCorrelation(), rig.sessionId, rig.term, rig.leader,
                cc::EventCode::OK, "", rig.image);
            rig.cycle(5);
        }
        CHECK(rig.client.isConnected() && !contains(notReady(rig, rig.fake.now), "storage_space"));
        rig.cycle(static_cast<int>(bound));
        CHECK_MSG(0 == rig.session.exitCode(), "an interrupted storage starvation ended the process");
    }
}

// ---- readiness from the session

TEST(session_readiness_conditions)
{
    gs::SessionSettings settings = sessionSettings();
    settings.requestTimeoutMs = 200;
    Rig rig(settings);
    gw::GatewayReadyBounds bounds;
    bounds.readyStaleMs = 3000;
    bounds.timeoutStreak = 3;
    CHECK(contains(notReady(rig, rig.fake.now, bounds), "session_connected"));
    rig.globalGate = money::GateState::SUSPENDED;
    rig.connect();
    CHECK(contains(notReady(rig, rig.fake.now, bounds), "keepalive_fresh")); // the first keepalive is 1 s after connect
    rig.cycle(1000);
    for (int round = 0; round < 2; ++round) // every reset twice
    {
        const std::int64_t openAt = rig.logPosition + 100; // newer than the report the registration read
        // gate SUSPENDED: /ready fails gate_open only, /ready/session holds
        std::vector<std::string> f = notReady(rig, rig.fake.now, bounds);
        std::string names;
        for (const std::string &n : f)
        {
            names += n + " ";
        }
        CHECK_MSG(std::vector<std::string>{ "gate_open" } == f, "round " + std::to_string(round) + ": " + names);
        CHECK(gw::failing(gw::gatewaySessionConditions(statusOf(rig))).empty());
        rig.push(rig.admission(0, money::GateState::OPEN, openAt));
        rig.cycle(3);
        CHECK(notReady(rig, rig.fake.now, bounds).empty());

        // no successful keepalive offer inside the bound
        CHECK(contains(notReady(rig, rig.fake.now + 3100 * MS, bounds), "keepalive_fresh"));

        // a timeout streak: N deadlines missed in a row -> not ready until one reply
        rig.muted = true;
        for (int i = 0; i < 3; ++i)
        {
            submitCreate(rig, 600 + 10 * round + i);
        }
        rig.cycle(250);
        CHECK(contains(notReady(rig, rig.fake.now, bounds), "timeout_streak"));
        rig.dropHeld();
        rig.muted = false;
        submitCreate(rig, 650 + round);
        rig.cycle(5);
        CHECK(!contains(notReady(rig, rig.fake.now, bounds), "timeout_streak"));

        // no leader: the egress image is gone
        rig.fake.closedImages[rig.image] = true;
        rig.cycle(2);
        f = notReady(rig, rig.fake.now, bounds);
        CHECK(contains(f, "session_connected") && contains(f, "session_registered"));
        CHECK(!gw::failing(gw::gatewaySessionConditions(statusOf(rig))).empty());
        rig.cycle(2500); // no NewLeaderEvent within 2 s: the session closes; reconnect and register
        rig.sessionId++;
        rig.image++;
        rig.globalGate = money::GateState::SUSPENDED;
        rig.logPosition += 10'000; // the next report is newer than every gate state seen so far
        rig.fake.pushSessionEvent(rig.fake.lastConnectCorrelation(), rig.sessionId, rig.term, rig.leader,
            cc::EventCode::OK, "", rig.image);
        rig.cycle(1100); // the new session's first keepalive is 1 s after its connect
        CHECK(rig.session.registrar().isRegistered());
    }
}

// ---- the decoder gates the registrar on the exact money schema version

TEST(session_adminack_of_another_version_never_registers)
{
    Rig rig;
    rig.answerRegistrations = false;
    rig.connect(false);
    CHECK(1 == rig.frames(80).size());
    std::vector<std::uint8_t> ack = rig.adminAck(rig.session.registrar().correlationId(), money::AdminResult::ACCEPTED);
    ack[6] = 7; // header version 7
    ack[7] = 0;
    rig.fake.pushAppMessage(rig.sessionId, ack, rig.image, rig.term);
    rig.cycle(3);
    CHECK_MSG(!rig.session.registrar().isRegistered(), "registered on a v7 AdminAck");
    CHECK(1 == rig.session.decoder().counters().refused[static_cast<std::size_t>(wire::Refusal::WRONG_VERSION)]);
    rig.fake.pushAppMessage(rig.sessionId, rig.adminAck(rig.session.registrar().correlationId(),
        money::AdminResult::ACCEPTED), rig.image, rig.term);
    rig.cycle(3);
    CHECK(rig.session.registrar().isRegistered());
}

// A core of another schema version turns readiness red by name; the first frame of this build's version clears it.
TEST(session_core_of_version_16_is_not_ready)
{
    Rig rig;
    rig.connect();
    rig.cycle(1000);
    const std::uint32_t streak = 5;
    CHECK(rig.session.registrar().isRegistered() && !contains(notReady(rig, rig.fake.now, { 3000, streak }), "core_version"));
    for (int round = 0; round < 2; ++round)
    {
        std::vector<std::uint8_t> v16 = rig.admission(0, money::GateState::SUSPENDED, rig.logPosition + 1000);
        v16[6] = 16;
        rig.push(v16);
        rig.cycle(3);
        const gw::Status s = statusOf(rig);
        CHECK(16 == s.coreUnknownVersion && 16 == rig.session.coreUnknownVersion());
        CHECK_MSG(s.registered && s.gateOpen, "a field of a version 16 frame was read");
        CHECK(gw::failing(gw::gatewaySessionConditions(s)) == std::vector<std::string>{ "core_version" });
        CHECK(notReady(rig, rig.fake.now) == std::vector<std::string>{ "core_version" });
        CHECK(contains(gw::failing(gw::streamReadyConditions(s, rig.fake.now, {})), "core_version"));
        CHECK(contains(gw::failing(gw::projectorReadyConditions(s, rig.fake.now, {})), "core_version"));
        // a stopped leader's late frame says nothing about the core of this term
        rig.fake.pushAppMessage(rig.sessionId, rig.orderFault(1), rig.image, rig.term - 1);
        rig.cycle(3);
        // an ignored template of this version is enough: the version is what was asked
        rig.push(rig.orderFault(1));
        rig.cycle(3);
        CHECK(-1 == rig.session.coreUnknownVersion() && notReady(rig, rig.fake.now).empty());
    }
}

// The core's check of itself after a leader change closes the gate for milliseconds: readiness holds and nothing is
// logged under 5 s; a check that lasts longer fails gate_open and is logged once. Any other reason fails it at once.
TEST(session_short_start_check_keeps_readiness)
{
    Rig rig;
    rig.connect();
    rig.cycle(1000);
    CHECK(notReady(rig, rig.fake.now).empty());
    const auto closed = [&rig](std::int64_t at) {
        rig.push(rig.admission(0, money::GateState::SUSPENDED, at, money::HaltedBy::NONE, true));
    };
    for (int round = 0; round < 2; ++round)
    {
        const std::int64_t at = rig.logPosition + 100 * (round + 1);
        closed(at);
        rig.cycle(4900); // a cycle is a millisecond
        CHECK_MSG(!statusOf(rig).gateOpen && notReady(rig, rig.fake.now).empty(), "a short start check turned readiness red");
        CHECK(static_cast<std::uint64_t>(round) == rig.session.counters().startCheckWarnings);
        rig.cycle(200);
        CHECK(notReady(rig, rig.fake.now) == std::vector<std::string>{ "gate_open" });
        const gw::Status s = statusOf(rig);
        for (const gw::Condition &c : gw::gatewayReadyConditions(s, rig.fake.now, {}))
        {
            CHECK_MSG(c.ok || c.detail == "the core has been checking itself after a restart or a leader change, or waiting "
                    "for an operator to open it, for " + std::to_string(s.startCheckMs) + " ms", c.detail);
        }
        rig.cycle(2000);
        CHECK(static_cast<std::uint64_t>(round + 1) == rig.session.counters().startCheckWarnings);
        rig.push(rig.admission(0, money::GateState::OPEN, at + 10));
        rig.cycle(3);
        CHECK(notReady(rig, rig.fake.now).empty() && -1 == statusOf(rig).startCheckMs);
    }
    rig.push(rig.admission(0, money::GateState::SUSPENDED, rig.logPosition + 1000)); // ADMIN
    rig.cycle(3);
    CHECK(notReady(rig, rig.fake.now) == std::vector<std::string>{ "gate_open" });
}

// ---- the version of the command headers

TEST(session_sender_version_follows_the_received_one)
{
    gs::SenderVersion v(14, 16);
    CHECK(14 == v.of(0) && 14 == v.of(1)); // no frame yet
    v.onFrame(1, 15);
    CHECK(15 == v.of(1));
    v.onFrame(1, 16);
    CHECK(16 == v.of(1));
    v.onFrame(1, 17); // above what this build can encode, and below the generation: no change
    v.onFrame(1, 13);
    CHECK(16 == v.of(1));
    v.onFrame(1, 15); // the last one, not the highest
    CHECK(15 == v.of(1));
    CHECK(14 == v.of(2)); // a new connection
    v.onFrame(2, 14);
    CHECK(14 == v.of(2));
}

// This build reads one version, so the session starts one below it here to show that it follows: a command submitted
// before the first frame of the core goes out in the version of that frame, and a reconnect starts low again.
TEST(session_stamps_the_version_the_core_speaks)
{
    const auto version = [](const Offered &o) { return openexchange::gateway::wire::versionOf(o.bytes.data()); };
    CHECK(15 == Rig().session.wireVersion());
    gs::SessionSettings settings = sessionSettings();
    settings.lowestWireVersion = 14;
    Rig rig(settings);
    submitCreate(rig, 700); // encoded before the connect
    CHECK(14 == rig.session.wireVersion());
    rig.answerRegistrations = false;
    rig.connect();
    CHECK(1 == rig.frames(80).size() && 15 == version(rig.frames(80)[0]));
    CHECK_MSG(14 == rig.session.wireVersion(), "the version moved without a frame of the core");
    rig.answerRegistrations = true;
    rig.cycle(400); // the registration is sent again and answered
    CHECK(15 == rig.session.wireVersion());
    CHECK(1 == rig.frames(50).size() && 15 == version(rig.frames(50)[0]));

    // a frame of a version this build does not read is refused and does not move it
    std::vector<std::uint8_t> newer = rig.admission(0, money::GateState::OPEN, rig.logPosition + 10);
    newer[6] = 16;
    rig.push(newer);
    rig.cycle(3);
    CHECK(16 == rig.session.coreUnknownVersion() && 15 == rig.session.wireVersion());

    rig.answerRegistrations = false;
    rig.sessionClosedByCluster();
    CHECK_MSG(14 == rig.session.wireVersion(), "a new connection kept the version of the old one");
    for (const Offered &o : rig.frames())
    {
        CHECK_MSG(15 == version(o), "template " + std::to_string(o.templateId) + " left with version " + std::to_string(version(o)));
    }
}

// Who halted a market comes from the AdmissionState of the halt and from every config report, the newer one: also after
// a leader change that hid a resume and a new halt.
TEST(session_halted_by_comes_from_admissions_and_reports)
{
    using H = money::HaltedBy;
    const auto haltedBy = [](Rig &rig) { return rig.session.config().marketGate(1)->haltedBy; };
    const auto halted = [](Rig &rig) { return rig.session.config().marketGate(1)->circuitBreaker; };
    Rig rig;
    rig.marketHaltedBy = H::OPERATOR; // halted before this session registered
    rig.connect();
    CHECK_MSG(halted(rig) && H::OPERATOR == haltedBy(rig), "the first report does not say who halted");

    rig.push(rig.admission(1, money::GateState::OPEN, rig.logPosition + 10));
    rig.cycle(3);
    CHECK(!halted(rig) && H::NONE == haltedBy(rig));
    rig.push(rig.admission(1, money::GateState::SUSPENDED, rig.logPosition + 20, H::OPERATOR));
    rig.cycle(3);
    CHECK(halted(rig) && H::OPERATOR == haltedBy(rig));

    // a new leader: meanwhile resumed and halted again, by the exchange
    rig.marketHaltedBy = H::AUTOMATIC;
    rig.logPosition += 1000;
    rig.newLeader(1);
    rig.cycle(20);
    CHECK(rig.session.registrar().isRegistered());
    CHECK_MSG(halted(rig) && H::AUTOMATIC == haltedBy(rig), "the report after a leader change does not say who halted");
}

// The core closes the gate for a reason this build does not know (bit 31): the session keeps the state, readiness fails
// gate_open, nothing is counted as refused, and an ordinary OPEN ends it.
TEST(session_a_gate_reason_without_a_name_closes_the_gate)
{
    Rig rig;
    rig.connect();
    rig.push(rig.admission(0, money::GateState::OPEN, 5000));
    rig.cycle(3);
    CHECK(rig.session.config().gateOpen());
    std::vector<std::uint8_t> frame = rig.admission(0, money::GateState::OPEN, 5100);
    const std::uint32_t reasons = 1u << 31;
    std::memcpy(frame.data() + 8 + money::AdmissionState::gateReasonsEncodingOffset(), &reasons, sizeof(reasons));
    rig.push(frame);
    rig.cycle(3);
    CHECK_MSG(!rig.session.config().gateOpen() && reasons == rig.session.config().global.reasons,
        "a gate closed for an unknown reason reads as open");
    gw::Status status;
    rig.session.fillStatus(status);
    CHECK(!status.gateOpen && 0 == status.decodeRefused);
    rig.push(rig.admission(0, money::GateState::OPEN, 5200));
    rig.cycle(3);
    CHECK(rig.session.config().gateOpen());
}

// ---- egress the session does not read: OrderFault is ignored and counted, a refused frame is logged rate limited

TEST(session_ignores_order_fault_and_rate_limits_refusals)
{
    Rig rig;
    rig.connect();
    rig.fake.pushAppMessage(rig.sessionId, rig.orderFault(rig.logPosition++), rig.image, rig.term);
    rig.fake.pushAppMessage(rig.sessionId, rig.orderFault(rig.logPosition++), rig.image, rig.term);
    rig.cycle(3);
    gw::Status status;
    rig.session.fillStatus(status);
    CHECK_MSG(0 == status.decodeRefused, "OrderFault counted as a refused frame");
    CHECK(2 == status.wireIgnored[0]);
    CHECK(0 == rig.session.counters().refusalWarnings);
    CHECK(rig.session.registrar().isRegistered());

    // 2500 refused frames (header version 7): three WARN lines, the 1st, the 1000th and the 2000th
    std::vector<std::uint8_t> v7 = rig.orderFault(1);
    v7[6] = 7;
    for (int n = 0; n < 2500; ++n)
    {
        rig.fake.pushAppMessage(rig.sessionId, v7, rig.image, rig.term);
        rig.cycle();
    }
    rig.cycle(5);
    rig.session.fillStatus(status);
    CHECK(2500 == status.decodeRefused);
    CHECK_MSG(3 == rig.session.counters().refusalWarnings,
        "refusal warnings " + std::to_string(rig.session.counters().refusalWarnings) + ", expected 3");
}

// ---- UNREGISTERED_SESSION is never an answer

TEST(session_unregistered_reject_registers_again)
{
    Rig rig;
    rig.connect();
    bool once = true;
    rig.rejectUnregistered = [&](std::int64_t) {
        const bool r = once;
        once = false;
        return r;
    };
    const std::size_t registrations = rig.frames(80).size();
    const std::uint64_t t = submitCreate(rig, 700);
    rig.cycle(20);
    const gs::Outcome *o = rig.outcomeOf(t);
    CHECK(nullptr != o && gs::OutcomeKind::REPLY == o->kind && nullptr != ackOf(*o));
    CHECK(nullptr == o || 2 == o->offers);
    CHECK(registrations + 1 == rig.frames(80).size());
    CHECK(1 == rig.session.counters().unregisteredRejects);
}

// ---- REJECTED registration is a configuration error

TEST(session_rejected_registration_is_exit_78)
{
    Rig rig;
    rig.registrationResult = money::AdminResult::REJECTED;
    rig.connect();
    CHECK(78 == rig.session.exitCode());
    const gs::SubmitResult r = rig.session.submit(gs::Command{ create(800) });
    CHECK(!r.accepted && gs::OutcomeKind::CORE_UNAVAILABLE == r.refusal);
}

// ---- the request table bound

TEST(session_full_table_is_overloaded)
{
    gs::SessionSettings settings = sessionSettings();
    settings.maxInflight = 3;
    Rig rig(settings);
    rig.answerQueries = false;
    rig.connect(); // the config read holds one slot until its deadline
    rig.muted = true;
    CHECK(rig.session.submit(gs::Command{ create(900) }).accepted);
    CHECK(rig.session.submit(gs::Command{ create(901) }).accepted);
    const gs::SubmitResult full = rig.session.submit(gs::Command{ create(902) });
    CHECK(!full.accepted && gs::OutcomeKind::OVERLOADED == full.refusal);
    CHECK(1 == rig.session.counters().refusedFull);
}
