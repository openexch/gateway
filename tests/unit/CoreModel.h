#ifndef GATEWAY_TESTS_CORE_MODEL_H
#define GATEWAY_TESTS_CORE_MODEL_H

// CoreModel - a model of the core's order side (FakeCore) for the consumers of the order event stream: StreamCore
// (StreamRig.h) and EventFollower and SnapshotStitch on their own (EventFollowerTest.cpp).
//
// FakeCore applies commands one log entry at a time (position += 100): a create, a fill, a cancel, a deposit or a query.
// Every order event gets the next eventSeq and the entry's position; the core's egress to the consumer's session is one
// queue in apply order (the per-session FIFO of the real core), holding live events, balance lines and query replies.
// The test can drop live frames (a hole), shrink the core's event ring, and decide when queries are answered. RequestOrderSnapshot
// pages are `pageSize` orders, as of the query's own position; RequestOrderEvents follows the core's rules (the head
// probe, the overrun, the page, the clamp); RequestUserBalances lists the nonzero assets.

#include <algorithm>
#include <cstdint>
#include <deque>
#include <map>
#include <utility>
#include <vector>

#include "gateway/common/EventFollower.h"
#include "gateway/common/SessionParts.h"
#include "gateway/common/Wire.h"

namespace gwtest { namespace core_model {

namespace follow = openexchange::gateway::follow;
namespace gs = openexchange::gateway::session;
namespace wire = openexchange::gateway::wire;
namespace money = openexchange::gateway::wire::money;

constexpr std::int64_t SCALE = 100'000'000LL;

class FakeCore : public follow::QueryPort
{
public:
    struct Query
    {
        std::uint64_t ticket = 0;
        gs::Command command;
    };
    struct Item
    {
        int kind = 0; // 0 event, 1 balance line, 2 reply
        wire::OrderEvent event;
        wire::BalanceUpdate line;
        gs::Outcome outcome;
    };

    gs::SubmitResult submit(gs::Command command) override
    {
        gs::SubmitResult r;
        r.accepted = true;
        r.ticket = ++nextTicket;
        const std::uint16_t t = gs::templateOf(command);
        submittedByTemplate[t]++;
        if (wire::tid::REQUEST_ORDER_EVENTS == t && std::get<wire::RequestOrderEvents>(command).maxEvents > 0)
        {
            replayQueries++;
        }
        pending.push_back(Query{ r.ticket, std::move(command) });
        std::size_t userQueries = 0;
        for (const Query &q : pending)
        {
            const std::uint16_t qt = gs::templateOf(q.command);
            userQueries += (wire::tid::REQUEST_ORDER_SNAPSHOT == qt || wire::tid::REQUEST_USER_BALANCES == qt) ? 1 : 0;
        }
        maxOutstandingUserQueries = std::max(maxOutstandingUserQueries, userQueries);
        return r;
    }

    // ---- commands (one log entry each)
    std::int64_t create(std::int64_t userId, std::int64_t quantity = 10 * SCALE)
    {
        position += 100;
        wire::OrderEvent e;
        e.orderId = ++nextOrderId;
        e.userId = userId;
        e.marketId = 1;
        e.eventKind = money::EventKind::ACCEPTED;
        e.status = money::OrderStatus::PENDING_NEW;
        e.side = money::Side::BUY;
        e.orderType = money::OrderType::LIMIT;
        e.timeInForce = money::TimeInForce::GTC;
        e.price = 100 * SCALE;
        e.quantity = quantity;
        e.remainingQty = quantity;
        e.holdAssetId = 0;
        e.holdAmount = quantity;
        e.holdRemaining = quantity;
        e.createdAtUs = timeBaseUs + position;
        e.updatedAtUs = timeBaseUs + position;
        e.meReason = 255;
        open[e.orderId] = e;
        emit(e);
        return e.orderId;
    }
    // `tradeId`: 0 = the next one; a trade has two orders, and both can be one user's
    void fill(std::int64_t orderId, std::int64_t quantity, std::int64_t tradeId = 0)
    {
        position += 100;
        wire::OrderEvent e = open.at(orderId);
        e.eventKind = money::EventKind::FILL;
        e.filledQty += quantity;
        e.remainingQty -= quantity;
        e.lastQty = quantity;
        e.lastPrice = e.price;
        e.tradeId = 0 == tradeId ? ++nextTradeId : tradeId;
        e.status = 0 == e.remainingQty ? money::OrderStatus::FILLED : money::OrderStatus::PARTIALLY_FILLED;
        e.updatedAtUs = timeBaseUs + position;
        fills[e.userId].push_back(e.tradeId);
        if (0 == e.remainingQty)
        {
            open.erase(orderId);
        }
        else
        {
            open[orderId] = e;
        }
        emit(e);
    }
    // The core's closing FILL of an order whose fills inside a replace window reached its quantity: tradeId 0 and
    // lastQty 0, the order FILLED. No trade belongs to it.
    void closeWithoutTrade(std::int64_t orderId)
    {
        position += 100;
        wire::OrderEvent e = open.at(orderId);
        e.eventKind = money::EventKind::FILL;
        e.lastQty = 0;
        e.lastPrice = 0;
        e.tradeId = 0;
        e.filledQty = e.quantity;
        e.remainingQty = 0;
        e.status = money::OrderStatus::FILLED;
        e.updatedAtUs = timeBaseUs + position;
        open.erase(orderId);
        emit(e);
    }
    void cancel(std::int64_t orderId)
    {
        position += 100;
        wire::OrderEvent e = open.at(orderId);
        e.eventKind = money::EventKind::CANCELLED;
        e.status = money::OrderStatus::CANCELLED;
        e.updatedAtUs = timeBaseUs + position;
        open.erase(orderId);
        emit(e);
    }
    void deposit(std::int64_t userId, std::int32_t assetId, std::int64_t amount)
    {
        position += 100;
        auto &b = balances[{ userId, assetId }];
        b.first += amount;
        Item i;
        i.kind = 1;
        i.line.userId = userId;
        i.line.assetId = assetId;
        i.line.available = b.first;
        i.line.locked = b.second;
        if (!dropBalances)
        {
            egress.push_back(i);
        }
    }

    // ---- queries
    void answerOne()
    {
        if (pending.empty())
        {
            return;
        }
        Query q = std::move(pending.front());
        pending.pop_front();
        position += 100; // every query is a log entry
        Item i;
        i.kind = 2;
        i.outcome.ticket = q.ticket;
        i.outcome.kind = gs::OutcomeKind::REPLY;
        i.outcome.templateId = gs::templateOf(q.command);
        if (auto *s = std::get_if<wire::RequestOrderSnapshot>(&q.command))
        {
            gs::SnapshotReply r;
            std::int64_t last = 0;
            bool more = false;
            for (const auto &[id, e] : open)
            {
                if (e.userId != s->userId || id <= s->fromOrderId)
                {
                    continue;
                }
                if (static_cast<int>(r.entries.size()) == pageSize)
                {
                    more = true;
                    break;
                }
                r.entries.push_back(entryOf(e));
                last = id;
            }
            if (0 != foreignRowUser)
            {
                // a misattributed reply (a defect upstream of the stream): a row of another user in this page
                wire::OrderSnapshotEntry f;
                f.orderId = 999'999;
                f.userId = foreignRowUser;
                f.marketId = 1;
                f.status = money::OrderStatus::NEW;
                f.side = money::Side::BUY;
                f.orderType = money::OrderType::LIMIT;
                f.timeInForce = money::TimeInForce::GTC;
                f.price = 100 * SCALE;
                f.quantity = SCALE;
                f.remainingQty = SCALE;
                r.entries.push_back(f);
            }
            r.end.entryCount = static_cast<std::int32_t>(r.entries.size());
            r.end.nextOrderId = more ? last : 0;
            r.end.asOfLogPosition = position;
            i.outcome.reply = std::move(r);
        }
        else if (auto *ev = std::get_if<wire::RequestOrderEvents>(&q.command))
        {
            gs::EventsReply r;
            const std::int64_t lastSeq = seq;
            const std::int64_t firstAvailable = std::max<std::int64_t>(1, lastSeq - ringCapacity + 1);
            r.end.firstAvailableSeq = 0 == ringCapacity ? lastSeq + 1 : firstAvailable;
            r.end.lastSeq = lastSeq;
            r.end.nextFromSeq = ev->fromEventSeq;
            if (ev->maxEvents > 0 && !(ev->fromEventSeq + 1 < r.end.firstAvailableSeq) && ev->fromEventSeq >= 0)
            {
                const std::int64_t max = std::min<std::int64_t>(ev->maxEvents, 4096);
                for (const wire::OrderEvent &e : events)
                {
                    if (e.eventSeq > ev->fromEventSeq && static_cast<std::int64_t>(r.events.size()) < max)
                    {
                        r.events.push_back(e);
                    }
                }
                r.end.count = static_cast<std::int32_t>(r.events.size());
                r.end.nextFromSeq = ev->fromEventSeq + r.end.count;
            }
            i.outcome.reply = std::move(r);
        }
        else if (auto *b = std::get_if<wire::RequestUserBalances>(&q.command))
        {
            gs::BalancesReply r;
            r.head.userId = b->userId;
            r.head.known = true;
            r.head.asOfLogPosition = position;
            for (const auto &[key, v] : balances)
            {
                if (key.first == b->userId && (0 != v.first || 0 != v.second))
                {
                    r.lines.push_back(wire::BalanceLine{ key.second, v.first, v.second });
                }
            }
            r.head.lineCount = static_cast<std::uint16_t>(r.lines.size());
            i.outcome.reply = std::move(r);
        }
        egress.push_back(std::move(i));
    }
    void answerAll()
    {
        while (!pending.empty())
        {
            answerOne();
        }
    }
    // every pending query ends unanswered at its deadline (OUTCOME_UNKNOWN)
    void failAll()
    {
        while (!pending.empty())
        {
            Query q = std::move(pending.front());
            pending.pop_front();
            Item i;
            i.kind = 2;
            i.outcome.ticket = q.ticket;
            i.outcome.kind = gs::OutcomeKind::OUTCOME_UNKNOWN;
            i.outcome.templateId = gs::templateOf(q.command);
            egress.push_back(std::move(i));
        }
    }
    // answers only the queries of one template (the others stay pending, in order)
    void answerOnly(std::uint16_t templateId)
    {
        std::deque<Query> keep;
        while (!pending.empty())
        {
            if (gs::templateOf(pending.front().command) == templateId)
            {
                answerOne();
            }
            else
            {
                keep.push_back(std::move(pending.front()));
                pending.pop_front();
            }
        }
        pending = std::move(keep);
    }

    // Hands the egress to `core` in order: anything with onLiveOrderEvent, onLiveBalance and onOutcome (StreamCore,
    // or a test's adapter around an EventFollower).
    template<typename Sink>
    void deliver(Sink &core, std::int64_t now)
    {
        while (!egress.empty())
        {
            Item i = std::move(egress.front());
            egress.pop_front();
            if (0 == i.kind)
            {
                core.onLiveOrderEvent(i.event, now);
            }
            else if (1 == i.kind)
            {
                core.onLiveBalance(i.line, now);
            }
            else
            {
                core.onOutcome(i.outcome, now);
            }
        }
    }

    std::vector<std::int64_t> openOf(std::int64_t userId) const
    {
        std::vector<std::int64_t> out;
        for (const auto &[id, e] : open)
        {
            if (e.userId == userId)
            {
                out.push_back(id);
            }
        }
        return out;
    }

    static wire::OrderSnapshotEntry entryOf(const wire::OrderEvent &e)
    {
        wire::OrderSnapshotEntry s;
        s.orderId = e.orderId;
        s.userId = e.userId;
        s.marketId = e.marketId;
        s.status = e.status;
        s.side = e.side;
        s.orderType = e.orderType;
        s.timeInForce = e.timeInForce;
        s.price = e.price;
        s.quantity = e.quantity;
        s.filledQty = e.filledQty;
        s.remainingQty = e.remainingQty;
        s.holdAssetId = e.holdAssetId;
        s.holdAmount = e.holdAmount;
        s.createdAtUs = e.createdAtUs;
        s.updatedAtUs = e.updatedAtUs;
        return s;
    }

    std::int64_t position = 1000;
    std::int64_t timeBaseUs = 0; // added to the position for an event's times (epoch microseconds)
    std::int64_t seq = 0;
    std::int64_t ringCapacity = 1 << 20;
    int pageSize = 3;
    std::int64_t foreignRowUser = 0; // non-zero: every snapshot page also carries an order of this user
    bool dropLive = false;
    bool dropBalances = false;
    std::vector<wire::OrderEvent> events;
    std::map<std::int64_t, wire::OrderEvent> open;
    std::map<std::pair<std::int64_t, std::int32_t>, std::pair<std::int64_t, std::int64_t>> balances;
    std::map<std::int64_t, std::vector<std::int64_t>> fills; // userId -> tradeIds
    std::deque<Query> pending;
    std::deque<Item> egress;
    std::map<std::uint16_t, std::uint64_t> submittedByTemplate;
    std::uint64_t replayQueries = 0;
    std::size_t maxOutstandingUserQueries = 0;
    std::uint64_t nextTicket = 0;
    std::int64_t nextOrderId = 100;
    std::int64_t nextTradeId = 0;

private:
    void emit(wire::OrderEvent &e)
    {
        e.eventSeq = ++seq;
        e.logPosition = position;
        events.push_back(e);
        if (!dropLive)
        {
            Item i;
            i.event = e;
            egress.push_back(i);
        }
    }
};

}}

#endif
