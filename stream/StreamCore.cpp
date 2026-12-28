#include "StreamCore.h"

#include <algorithm>
#include <cinttypes>

#include "gateway/common/Api.h"
#include "gateway/common/Rest.h"

namespace openexchange { namespace gateway { namespace stream {

namespace rt = cluster_tools::runtime;

namespace {

constexpr std::int64_t MS = 1'000'000LL;
// closed sockets and expired lingers are looked for this often (a sweep step, not a bound of anything)
constexpr std::int64_t SWEEP_NS = 20 * MS;

std::string channelsJson(unsigned channels)
{
    std::string out = "[";
    bool first = true;
    for (const auto &[bit, name] : { std::pair{ channel::ORDERS, "orders" }, std::pair{ channel::FILLS, "fills" },
             std::pair{ channel::BALANCES, "balances" }, std::pair{ channel::ENGINE, "engine" } })
    {
        if (0 != (channels & bit))
        {
            out += (first ? "\"" : ",\"") + std::string(name) + "\"";
            first = false;
        }
    }
    return out + "]";
}

Text text(std::string s)
{
    return std::make_shared<const std::string>(std::move(s));
}

std::string rowJson(const std::variant<wire::OrderSnapshotEntry, wire::OrderEvent> &v)
{
    return std::visit([](const auto &row) { return rest::orderJson(row); }, v);
}

// A fill frame is a trade of the user: a FILL with tradeId 0 (the core closing an order whose fills inside a replace
// window reached its quantity) names none and goes out as an order frame only, so a user's fill frames and the user's
// fills rows are the same set.
bool isFill(const wire::OrderEvent &e)
{
#ifdef GW_NC_FILL_ZERO_TRADE
    return wire::money::EventKind::FILL == e.eventKind; // test build only: every FILL is a fill frame
#else
    return wire::money::EventKind::FILL == e.eventKind && e.tradeId > 0;
#endif
}

// the follower's gap reasons are the first three resync reasons
ResyncReason resyncOf(follow::GapReason reason) noexcept
{
    switch (reason)
    {
        case follow::GapReason::EVENT_GAP: return ResyncReason::EVENT_GAP;
        case follow::GapReason::LEADER_CHANGE: return ResyncReason::LEADER_CHANGE;
        case follow::GapReason::SESSION_LOST: return ResyncReason::SESSION_LOST;
    }
    return ResyncReason::EVENT_GAP;
}

follow::EventFollowerSettings followerSettings(const StreamCoreSettings &s)
{
    follow::EventFollowerSettings f;
    f.eventWindow = s.eventWindow;
    f.replayPage = s.replayPage;
    f.gapBufferEvents = s.gapBufferEvents;
    f.headProbeMs = s.headProbeMs;
    f.logName = "stream";
    f.overrunConsequence = "every connection resyncs";
    return f;
}

}

const char *nameOf(ResyncReason reason) noexcept
{
    switch (reason)
    {
        case ResyncReason::EVENT_GAP: return "EVENT_GAP";
        case ResyncReason::LEADER_CHANGE: return "LEADER_CHANGE";
        case ResyncReason::SESSION_LOST: return "SESSION_LOST";
        case ResyncReason::RESUME_TOO_OLD: return "RESUME_TOO_OLD";
    }
    return "?";
}

StreamCore::StreamCore(StreamCoreSettings settings, QueryPort &queries, ConfigSource config, rt::LogRing *log,
    StreamStats *stats) :
    m_settings(settings), m_queries(queries), m_config(std::move(config)), m_log(log),
    m_stats(nullptr == stats ? m_ownStats : *stats), m_follower(followerSettings(settings), queries, *this, log, &m_stats)
{
}

StreamCore::~StreamCore() = default;

bool StreamCore::userCached(std::int64_t userId) const
{
    const auto it = m_users.find(userId);
    return it != m_users.end() && (Cache::READY == it->second.orders || Bal::READY == it->second.bal);
}

// ================================================================ the core session

void StreamCore::onRegistered(std::uint64_t sessionEpoch, std::int64_t leadershipTermId, std::int64_t nowNs)
{
    // the follower arms the head probe at the first registration and opens a gap from the watermark at a later one
    const follow::EventFollower::Registration registration = m_follower.onRegistered(sessionEpoch, leadershipTermId);
    if (registration.first)
    {
        return;
    }
    const ResyncReason reason = resyncOf(registration.reason);
    logLine(rt::LogLevel::INFO, nowNs, "stream: registered again (%s, session epoch %" PRIu64 ", term %" PRId64
        "): replaying from eventSeq %" PRId64 ", every cache dropped, balances read again", nameOf(reason), sessionEpoch,
        leadershipTermId, m_follower.watermark());
    // every cache is derived from the session that ended; a stitch in flight stays (its pages are re-offered by the
    // session and it waits for the replay the follower opened)
    std::vector<std::int64_t> idle;
    for (auto &[id, u] : m_users)
    {
        if (u.conns.empty())
        {
            idle.push_back(id);
            continue;
        }
        if (Cache::READY == u.orders)
        {
            u.orders = Cache::NONE;
            u.open.clear();
        }
        u.bal = Bal::NONE;
        u.balances.clear();
        if (wantsBalances(u))
        {
            startBalances(u); // the lines of the outage are gone: the user's balances are read again and sent as a snapshot
        }
    }
    for (const std::int64_t id : idle)
    {
        dropUser(id);
    }
}

void StreamCore::onLiveOrderEvent(const wire::OrderEvent &event, std::int64_t nowNs)
{
    m_follower.onLiveOrderEvent(event, nowNs);
}

void StreamCore::onLiveBalance(const wire::BalanceUpdate &line, std::int64_t)
{
    const auto it = m_users.find(line.userId);
    if (it == m_users.end())
    {
        return;
    }
    User &u = it->second;
    if (Bal::LOADING == u.bal)
    {
        // older than the UserBalances reply still to come (one egress queue per session, apply order): not kept; it
        // still goes to the connections that show an older amount
        m_stats.staleBalanceLines.fetch_add(1, std::memory_order_relaxed);
    }
    else if (Bal::READY == u.bal)
    {
        u.balances[line.assetId] = { line.available, line.locked };
    }
    else
    {
        return;
    }
    Text frame;
    for (const std::uint64_t cid : u.conns)
    {
        Conn *c = conn(cid);
        if (nullptr == c || !c->balancesActive)
        {
            continue;
        }
        if (!frame)
        {
            const std::string code = assetCode(line.assetId);
            frame = text("{\"type\":\"balance\",\"assetId\":" + api::quote(std::to_string(line.assetId)) + ",\"asset\":" +
                (code.empty() ? std::string("null") : api::quote(code)) + ",\"available\":" +
                api::quote(rest::formatMoney(line.available)) + ",\"locked\":" + api::quote(rest::formatMoney(line.locked)) +
                "}");
        }
        enqueue(*c, frame);
    }
}

void StreamCore::onAdmission(const wire::AdmissionState &a)
{
    if (m_conns.empty())
    {
        return;
    }
    const Text frame = text("{\"type\":\"admission\",\"marketId\":" + api::quote(std::to_string(a.marketId)) + ",\"gate\":" +
        api::quote(wire::money::GateState::c_str(a.gateState)) + ",\"reasons\":" + rest::gateReasonsJson(a.gateReasons) +
        ",\"circuitBreaker\":" + (a.circuitBreaker ? "true" : "false") + ",\"haltedBy\":" +
        rest::haltedByJson(a.haltedBy) + "}");
    for (auto &[id, c] : m_conns)
    {
        if (!c.anonymous) // the admission gate goes to signed-in connections only
        {
            enqueue(c, frame);
        }
    }
}

// an anonymous connection gets engine and election frames while it holds the engine channel; a signed-in one always
static bool wantsEngine(bool anonymous, unsigned subscribed) noexcept
{
    return !anonymous || 0 != (subscribed & channel::ENGINE);
}

void StreamCore::onEngineStatus(Text frame)
{
    m_engineStatus = std::move(frame);
    for (auto &[id, c] : m_conns)
    {
        if (wantsEngine(c.anonymous, c.subscribed))
        {
            enqueue(c, m_engineStatus, ENGINE_FRAME_KEY);
        }
    }
}

void StreamCore::onEngineEvent(const Text &frame)
{
    for (auto &[id, c] : m_conns)
    {
        if (wantsEngine(c.anonymous, c.subscribed))
        {
            enqueue(c, frame);
        }
    }
}

bool StreamCore::onOutcome(const session::Outcome &o, std::int64_t nowNs)
{
    if (m_follower.onOutcome(o, nowNs))
    {
        return true; // a replay, backfill or head probe
    }
    const auto it = m_outstanding.find(o.ticket);
    if (it == m_outstanding.end())
    {
        return false;
    }
    const Work w = it->second;
    m_outstanding.erase(it);
    m_outstandingUserWork--;
    const auto *snapshot = std::get_if<session::SnapshotReply>(&o.reply);
    const auto *balances = std::get_if<session::BalancesReply>(&o.reply);
    const bool answered = session::OutcomeKind::REPLY == o.kind &&
        ((WorkKind::SNAPSHOT_PAGE == w.kind && nullptr != snapshot) || (WorkKind::BALANCES == w.kind && nullptr != balances));
    if (!answered)
    {
        m_stats.queryFailures.fetch_add(1, std::memory_order_relaxed);
        logLine(rt::LogLevel::WARN, nowNs, "stream: a %s query ended %s; asked again",
            WorkKind::SNAPSHOT_PAGE == w.kind ? "snapshot" : "balance",
            session::OutcomeKind::REPLY == o.kind ? "with a reject" : session::nameOf(o.kind));
        retryLater(w);
        return true;
    }
    switch (w.kind)
    {
        case WorkKind::SNAPSHOT_PAGE:
        {
            const auto u = m_users.find(w.userId);
            if (u != m_users.end() && Cache::STITCHING == u->second.orders && u->second.stitchGen == w.gen)
            {
                onSnapshotPage(u->second, *snapshot);
            }
            break;
        }
        case WorkKind::BALANCES:
        {
            const auto u = m_users.find(w.userId);
            if (u != m_users.end() && Bal::LOADING == u->second.bal && u->second.balGen == w.gen)
            {
                onBalancesReply(u->second, *balances);
            }
            break;
        }
    }
    return true;
}

void StreamCore::retryLater(const Work &w)
{
    const auto it = m_users.find(w.userId);
    if (it == m_users.end())
    {
        return;
    }
    User &u = it->second;
    const bool wanted = WorkKind::SNAPSHOT_PAGE == w.kind ? Cache::STITCHING == u.orders && u.stitchGen == w.gen
                                                          : Bal::LOADING == u.bal && u.balGen == w.gen;
    if (wanted)
    {
        queueRead(u, w.kind); // the same page (or read) again
    }
}

// ================================================================ events (the follower's listener)

void StreamCore::onInOrder(const wire::OrderEvent &event)
{
    route(event);
}

void StreamCore::route(const wire::OrderEvent &e)
{
    const auto it = m_users.find(e.userId);
    if (it == m_users.end())
    {
        return;
    }
    User &u = it->second;
    if (Cache::READY == u.orders)
    {
        follow::applyEvent(u.open, e);
    }
    Text order;
    Text fill;
    for (const std::uint64_t cid : u.conns)
    {
        Conn *c = conn(cid);
        if (nullptr == c)
        {
            continue;
        }
        if (c->ordersActive)
        {
            if (!order)
            {
                order = orderFrame(e);
            }
            enqueue(*c, order, e.orderId);
        }
        if (c->fillsActive && isFill(e))
        {
            if (!fill)
            {
                fill = fillFrame(e);
            }
#ifdef GW_NC_COALESCE_FILLS
            enqueue(*c, fill, -e.orderId); // test-only control: fills of one order coalesce
#else
            enqueue(*c, fill);
#endif
        }
    }
}

void StreamCore::onCaughtUp()
{
    std::vector<std::int64_t> waiting;
    for (auto &[id, u] : m_users)
    {
        if (Cache::STITCHING == u.orders && u.stitch.pagesDone())
        {
            waiting.push_back(id);
        }
    }
    for (const std::int64_t id : waiting)
    {
        const auto it = m_users.find(id);
        if (it != m_users.end())
        {
            finishStitch(it->second);
        }
    }
}

// Order events were lost (or may have been, before the first eventSeq known). Balance lines may be among the lost frames,
// and nothing replays them. A balance line lost alone never gets here: see StreamCore.h.
void StreamCore::onHole()
{
#ifndef GW_NC_HOLE_KEEPS_BALANCES
    for (auto &[id, u] : m_users)
    {
        if (Bal::READY != u.bal)
        {
            continue; // a read under way is answered after the loss: its reply holds what the lost lines said
        }
        u.bal = Bal::NONE;
        u.balances.clear();
        if (wantsBalances(u))
        {
            startBalances(u);
        }
    }
#endif
}

// The follower cleared its window and moved the watermark past a hole; the buffered events above it follow (routed).
void StreamCore::onOverrun(follow::GapReason gapReason)
{
#ifdef GW_NC_SILENT_OVERRUN
    return; // test-only control: a hole nobody is told about
#endif
    const ResyncReason reason = resyncOf(gapReason);
    // every order cache and stitch is void; the balances were read again when the hole was seen (onHole)
    for (auto &[id, u] : m_users)
    {
        u.orders = Cache::NONE;
        u.open.clear();
        u.stitch.reset();
        u.stitchGen = ++m_generation;
    }
    std::vector<Conn *> order;
    order.reserve(m_conns.size());
    for (auto &[id, c] : m_conns)
    {
        order.push_back(&c);
    }
    std::sort(order.begin(), order.end(), [](const Conn *a, const Conn *b) { return a->openOrder < b->openOrder; });
    for (Conn *c : order)
    {
        if (c->closing || 0 == (c->subscribed & (channel::ORDERS | channel::FILLS)))
        {
            continue;
        }
        sendResync(*c, reason);
        if (c->closing)
        {
            continue;
        }
        c->resumePending = false;
        if (0 != (c->subscribed & channel::ORDERS))
        {
            c->ordersAgain = c->ordersAgain || c->ordersActive;
            c->ordersActive = false;
            c->ordersPending = true;
            if (0 != (c->subscribed & channel::FILLS))
            {
                c->fillsActive = false;
                c->fillsWithOrders = true;
            }
        }
        else
        {
            c->fillsActive = true;
        }
    }
    // re-snapshots in the order of the oldest connection (the scheduler paces them through the budget)
    for (Conn *c : order)
    {
        if (!c->closing && !c->anonymous)
        {
            ensureSnapshots(*c, m_users.at(c->userId));
        }
    }
}

// ================================================================ users, caches and the stitch

StreamCore::User &StreamCore::userOf(std::int64_t userId)
{
    User &u = m_users[userId];
    u.id = userId;
    return u;
}

void StreamCore::dropUser(std::int64_t userId)
{
    m_users.erase(userId); // queued work for it is skipped by the scheduler
}

void StreamCore::startStitch(User &u)
{
    u.orders = Cache::STITCHING;
    u.stitchGen = ++m_generation;
    u.stitch.reset();
    u.open.clear();
    queueRead(u, WorkKind::SNAPSHOT_PAGE);
}

void StreamCore::onSnapshotPage(User &u, const session::SnapshotReply &r)
{
    std::uint64_t foreign = 0;
    const bool last = u.stitch.addPage(r, u.id, foreign);
    if (0 != foreign)
    {
        m_stats.foreignSnapshotRows.fetch_add(foreign, std::memory_order_relaxed);
    }
    if (!last)
    {
        queueRead(u, WorkKind::SNAPSHOT_PAGE, true); // the user's next page before other users
        return;
    }
    finishStitch(u);
}

void StreamCore::finishStitch(User &u)
{
    follow::SnapshotStitch::Result r;
    switch (u.stitch.fold(m_follower, u.id, r))
    {
        case follow::SnapshotStitch::Fold::WAIT:
            return; // the window must hold every event up to the last page's position: onCaughtUp() comes back
        case follow::SnapshotStitch::Fold::RESTART:
            startStitch(u); // the window lost an event of the span: read the pages again
            return;
        case follow::SnapshotStitch::Fold::DONE:
            break;
    }
    std::vector<const wire::OrderEvent *> foldedFills;
    for (const wire::OrderEvent *e : r.folded)
    {
        if (isFill(*e))
        {
            foldedFills.push_back(e);
        }
    }
    const std::vector<const wire::OrderEvent *> &following = r.following;
    std::string rows;
    for (const auto &[orderId, row] : r.rows)
    {
        rows += (rows.empty() ? "" : ",") + rowJson(row.v);
    }
    const auto snapshotAsOf = [&rows](std::int64_t seq) {
        return text("{\"type\":\"snapshot\",\"channel\":\"orders\",\"asOf\":{\"eventSeq\":" + std::to_string(seq) +
            "},\"orders\":[" + rows + "]}");
    };
    const Text snapshotText = snapshotAsOf(r.asOfSeq);
    // with folded fills behind it, the position a client may resume from is in front of the first of them
#ifdef GW_NC_SNAPSHOT_AS_OF_END
    const Text snapshotBeforeFills = snapshotText; // test-only control: asOf is the end of the span
#else
    const Text snapshotBeforeFills = foldedFills.empty() ? snapshotText : snapshotAsOf(foldedFills.front()->eventSeq - 1);
#endif
    u.open = std::move(r.rows);
    for (const wire::OrderEvent *e : following)
    {
        follow::applyEvent(u.open, *e);
    }
    u.orders = Cache::READY;
    for (const std::uint64_t cid : u.conns)
    {
        Conn *c = conn(cid);
        if (nullptr == c || !c->ordersPending)
        {
            continue;
        }
        const bool fillsNow = c->fillsWithOrders;
        enqueue(*c, fillsNow ? snapshotBeforeFills : snapshotText);
        if (fillsNow)
        {
            for (const wire::OrderEvent *e : foldedFills)
            {
                enqueue(*c, fillFrame(*e)); // a fill is never dropped by folding
            }
        }
        for (const wire::OrderEvent *e : following)
        {
            enqueue(*c, orderFrame(*e), e->orderId);
            if (fillsNow && isFill(*e))
            {
                enqueue(*c, fillFrame(*e));
            }
        }
        if (c->closing)
        {
            continue;
        }
        c->ordersPending = false;
        c->ordersActive = true;
        if (fillsNow)
        {
            c->fillsWithOrders = false;
            c->fillsActive = true;
        }
    }
}

void StreamCore::serveOrdersFromCache(User &u, Conn &c)
{
    std::string snapshot = "{\"type\":\"snapshot\",\"channel\":\"orders\",\"asOf\":{\"eventSeq\":" +
        std::to_string(m_follower.watermark()) + "},\"orders\":[";
    bool first = true;
    for (const auto &[orderId, row] : u.open)
    {
        snapshot += (first ? "" : ",") + rowJson(row.v);
        first = false;
    }
    snapshot += "]}";
    enqueue(c, text(std::move(snapshot)));
    m_stats.cacheServes.fetch_add(1, std::memory_order_relaxed);
    if (c.closing)
    {
        return;
    }
    c.ordersPending = false;
    c.ordersActive = true;
    if (c.fillsWithOrders)
    {
        c.fillsWithOrders = false;
        c.fillsActive = true;
    }
}

bool StreamCore::wantsBalances(const User &u)
{
    for (const std::uint64_t cid : u.conns)
    {
        const Conn *c = conn(cid);
        if (nullptr != c && 0 != (c->subscribed & channel::BALANCES))
        {
            return true;
        }
    }
    return false;
}

void StreamCore::startBalances(User &u)
{
    u.bal = Bal::LOADING;
    u.balGen = ++m_generation;
    u.heldReply.reset();
    queueRead(u, WorkKind::BALANCES);
}

void StreamCore::onBalancesReply(User &u, const session::BalancesReply &r)
{
#ifdef GW_NC_BALANCE_REPLY_LAST
    // test-only control: the reply is applied a cycle later, after the newer lines that followed it
    if (!u.heldReply)
    {
        u.heldReply = r;
        u.bal = Bal::READY;
        return;
    }
    u.heldReply.reset();
#endif
    u.balances.clear();
    for (const wire::BalanceLine &l : r.lines)
    {
        u.balances[l.assetId] = { l.available, l.locked };
    }
    u.bal = Bal::READY;
    for (const std::uint64_t cid : u.conns)
    {
        Conn *c = conn(cid);
        if (nullptr != c && 0 != (c->subscribed & channel::BALANCES) && (c->balancesPending || c->balancesActive))
        {
            sendBalanceSnapshot(u, *c);
        }
    }
}

void StreamCore::sendBalanceSnapshot(User &u, Conn &c)
{
    std::map<std::int32_t, std::pair<std::int64_t, std::int64_t>> rows;
    const std::shared_ptr<const session::CoreConfig> config = m_config ? m_config() : nullptr;
    if (config)
    {
        for (const wire::AssetConfig &a : config->assets)
        {
            rows[a.assetId] = { 0, 0 };
        }
    }
    for (const auto &[assetId, v] : u.balances)
    {
        rows[assetId] = v;
    }
    std::string out = "{\"type\":\"snapshot\",\"channel\":\"balances\",\"assets\":[";
    bool first = true;
    for (const auto &[assetId, v] : rows)
    {
        const std::string code = assetCode(assetId);
        out += (first ? "" : ",") + std::string("{\"assetId\":") + api::quote(std::to_string(assetId)) + ",\"asset\":" +
            (code.empty() ? std::string("null") : api::quote(code)) + ",\"available\":" +
            api::quote(rest::formatMoney(v.first)) + ",\"locked\":" + api::quote(rest::formatMoney(v.second)) + "}";
        first = false;
    }
    out += "]}";
    enqueue(c, text(std::move(out)));
    if (!c.closing)
    {
        c.balancesPending = false;
        c.balancesActive = true;
    }
}

std::string StreamCore::assetCode(std::int32_t assetId) const
{
    const std::shared_ptr<const session::CoreConfig> config = m_config ? m_config() : nullptr;
    if (config)
    {
        for (const wire::AssetConfig &a : config->assets)
        {
            if (a.assetId == assetId)
            {
                return rest::fixedText(a.code.data(), a.code.size());
            }
        }
    }
    return std::string();
}

// ================================================================ connections

StreamCore::Conn *StreamCore::conn(std::uint64_t connId)
{
    const auto it = m_conns.find(connId);
    return it == m_conns.end() ? nullptr : &it->second;
}

void StreamCore::open(std::uint64_t connId, std::int64_t userId, std::shared_ptr<Outlet> outlet, std::int64_t)
{
    const auto found = m_users.find(userId);
    if (found != m_users.end() &&
        found->second.conns.size() >= static_cast<std::size_t>(m_settings.userMaxConnections))
    {
        // WsServer reserves this quota before OPEN. Keep the state owner bounded too, so another producer of commands
        // cannot append past the same per-user limit or consume the shared connection state indefinitely.
        m_stats.userRefusedCapacity.fetch_add(1, std::memory_order_relaxed);
        outlet->close(close_code::CAPACITY, "USER_CAPACITY");
        return;
    }
    Conn &c = m_conns[connId];
    c.id = connId;
    c.userId = userId;
    c.openOrder = ++m_nextOpenOrder;
    c.out = std::move(outlet);
    User &u = userOf(userId);
    u.conns.push_back(connId);
    u.lingerUntilNs = -1;
    m_stats.connections.store(static_cast<std::int64_t>(m_conns.size()), std::memory_order_relaxed);
    if (m_engineStatus)
    {
        enqueue(c, m_engineStatus, ENGINE_FRAME_KEY);
    }
}

void StreamCore::openAnonymous(std::uint64_t connId, std::shared_ptr<Outlet> outlet, std::int64_t)
{
    Conn &c = m_conns[connId];
    c.id = connId;
    c.userId = 0;
    c.anonymous = true;
    c.openOrder = ++m_nextOpenOrder;
    c.out = std::move(outlet);
    c.subscribed = channel::ENGINE;
    m_stats.connections.store(static_cast<std::int64_t>(m_conns.size()), std::memory_order_relaxed);
    enqueue(c, text("{\"type\":\"subscribed\",\"channels\":" + channelsJson(c.subscribed) + "}"));
    if (m_engineStatus)
    {
        enqueue(c, m_engineStatus, ENGINE_FRAME_KEY);
    }
}

void StreamCore::subscribe(std::uint64_t connId, unsigned channels, std::optional<std::int64_t> resumeFrom,
    std::int64_t nowNs, std::int64_t frameUserId)
{
    Conn *c = conn(connId);
    if (nullptr == c || c->closing)
    {
        return;
    }
    if (c->anonymous)
    {
        // the I/O side refuses every other channel and a resume; whatever reaches here, only `engine` is taken
        const unsigned added = channels & channel::ENGINE & ~c->subscribed;
        c->subscribed |= channels & channel::ENGINE;
        enqueue(*c, text("{\"type\":\"subscribed\",\"channels\":" + channelsJson(c->subscribed) + "}"));
        if (0 != added && m_engineStatus)
        {
            enqueue(*c, m_engineStatus, ENGINE_FRAME_KEY);
        }
        return;
    }
#ifdef GW_NC_ROUTE_BY_FRAME_USER
    // test-only control: the router takes the user a client frame names
    if (frameUserId > 0 && frameUserId != c->userId)
    {
        User &old = m_users.at(c->userId);
        old.conns.erase(std::remove(old.conns.begin(), old.conns.end(), connId), old.conns.end());
        c->userId = frameUserId;
        userOf(frameUserId).conns.push_back(connId);
    }
#else
    (void)frameUserId;
#endif
    if (!m_settings.balanceStream && 0 != (channels & channel::BALANCES))
    {
        enqueue(*c, text("{\"type\":\"error\",\"code\":\"FEATURE_DISABLED\",\"error\":\"the balances channel is off on "
            "this stream (STREAM_BALANCE_STREAM)\"}"));
        channels &= ~channel::BALANCES;
    }
    const unsigned added = channels & ~c->subscribed;
    c->subscribed |= channels;
    enqueue(*c, text("{\"type\":\"subscribed\",\"channels\":" + channelsJson(c->subscribed) + "}"));
    if (c->closing)
    {
        return;
    }
    User &u = m_users.at(c->userId);
    const unsigned seq = added & (channel::ORDERS | channel::FILLS);
    if (resumeFrom.has_value() && 0 != seq)
    {
        // a second resume while one is still being served: from the older of the two positions, for both
        c->resumeFrom = c->resumePending ? std::min(c->resumeFrom, *resumeFrom) : *resumeFrom;
        c->resumePending = true;
        c->resumeRepeats = true;
        c->resumeChannels |= seq;
    }
    else
    {
        if (0 != (added & channel::ORDERS))
        {
            c->ordersPending = true;
            if (0 != (added & channel::FILLS))
            {
                c->fillsWithOrders = true;
            }
        }
        if (0 != (added & channel::FILLS) && 0 == (added & channel::ORDERS))
        {
            if (c->ordersPending)
            {
                c->fillsWithOrders = true;
            }
            else
            {
                c->fillsActive = true;
            }
        }
    }
    if (0 != (added & channel::BALANCES))
    {
        c->balancesPending = true;
    }
    ensureSnapshots(*c, u);
    if (c->resumePending && !gapOpen())
    {
        processResume(*c, nowNs);
    }
}

void StreamCore::unsubscribe(std::uint64_t connId, unsigned channels)
{
    Conn *c = conn(connId);
    if (nullptr == c || c->closing)
    {
        return;
    }
    c->subscribed &= ~channels;
    if (0 != (channels & channel::ORDERS))
    {
        c->ordersActive = false;
        c->ordersPending = false;
        c->ordersAgain = false;
        if (c->fillsWithOrders)
        {
            c->fillsWithOrders = false;
            c->fillsActive = 0 != (c->subscribed & channel::FILLS); // fills go on without the order snapshot
        }
    }
    if (0 != (channels & channel::FILLS))
    {
        c->fillsActive = false;
        c->fillsWithOrders = false;
    }
    if (0 != (channels & channel::BALANCES))
    {
        c->balancesActive = false;
        c->balancesPending = false;
    }
    c->resumeChannels &= c->subscribed;
    if (0 == c->resumeChannels)
    {
        c->resumePending = false;
    }
    enqueue(*c, text("{\"type\":\"subscribed\",\"channels\":" + channelsJson(c->subscribed) + "}"));
}

void StreamCore::ping(std::uint64_t connId)
{
    Conn *c = conn(connId);
    if (nullptr == c || c->closing)
    {
        return;
    }
#ifdef GW_NC_NO_HEARTBEAT
    const bool live = false; // test-only control: no watermark in pong
#else
    const bool live = (c->ordersActive || c->fillsActive) && !c->resumePending && m_follower.watermark() >= 0;
#endif
    enqueue(*c, text(std::string("{\"type\":\"pong\",\"eventSeq\":") +
        (live ? std::to_string(m_follower.watermark()) : "null") + "}"));
}

void StreamCore::gone(std::uint64_t connId, std::int64_t nowNs)
{
    removeConn(connId, nowNs);
}

void StreamCore::ensureSnapshots(Conn &c, User &u)
{
    if (c.closing)
    {
        return;
    }
    if (c.ordersPending)
    {
        if (Cache::READY == u.orders)
        {
            serveOrdersFromCache(u, c);
        }
        else if (Cache::NONE == u.orders)
        {
            startStitch(u);
        }
        else
        {
            promoteRead(u, WorkKind::SNAPSHOT_PAGE);
        }
    }
    if (c.balancesPending && !c.closing)
    {
        if (Bal::READY == u.bal)
        {
            sendBalanceSnapshot(u, c);
            m_stats.cacheServes.fetch_add(1, std::memory_order_relaxed);
        }
        else if (Bal::NONE == u.bal)
        {
            startBalances(u);
        }
        else
        {
            promoteRead(u, WorkKind::BALANCES);
        }
    }
}

void StreamCore::processResume(Conn &c, std::int64_t)
{
    if (!c.resumePending || c.closing)
    {
        return;
    }
    const std::int64_t n = c.resumeFrom;
    bool tooOld = false;
    if (n > m_follower.watermark())
    {
        if (m_follower.coreLastSeq() >= 0 && n > m_follower.coreLastSeq())
        {
            tooOld = true; // ahead of the core itself (a cursor from another genesis): it can never be served
        }
        else
        {
            return; // this stream is behind the client: served once the watermark passes it
        }
    }
    const std::int64_t first = windowFirstSeq();
    // the first event the replay reads: event N itself when its fill may have to go again (there is no event 0)
#ifdef GW_NC_RESUME_ABOVE_ONLY
    const std::int64_t start = n + 1; // test-only control: only what is above N
#else
    const std::int64_t start = c.resumeRepeats && 0 != (c.resumeChannels & channel::FILLS) && n > 0 ? n : n + 1;
#endif
#ifdef GW_NC_REPLAY_OVER_A_HOLE
    const bool held = true; // test-only control: the window serves a resume it no longer covers
#else
    const bool held = first <= start;
#endif
    if (!tooOld && held)
    {
        replayFromWindow(c, 0 != (c.resumeChannels & channel::ORDERS), 0 != (c.resumeChannels & channel::FILLS));
        return;
    }
    if (!tooOld)
    {
        const std::int64_t need = first - start;
        const std::int64_t coreFirst = m_follower.coreFirstAvailable();
        const bool ringCovers = coreFirst < 0 || start >= coreFirst;
        const bool fits = static_cast<std::int64_t>(m_follower.windowSize()) + need <= m_settings.eventWindow;
        if (ringCovers && fits && n >= 0)
        {
            if (!m_follower.backfillRunning())
            {
                m_follower.startBackfill(start - 1);
            }
            else if (start - 1 < m_follower.backfillFrom())
            {
                // older than the round in progress: the next round, once this one ends
            }
            return;
        }
        tooOld = true;
    }
    const unsigned ch = c.resumeChannels;
    c.resumePending = false;
    c.resumeChannels = 0;
    sendResync(c, ResyncReason::RESUME_TOO_OLD);
    if (c.closing)
    {
        return;
    }
    if (0 != (ch & channel::ORDERS))
    {
        c.ordersPending = true;
        if (0 != (ch & channel::FILLS))
        {
            c.fillsWithOrders = true;
        }
    }
    else if (0 != (ch & channel::FILLS))
    {
        c.fillsActive = true;
    }
    ensureSnapshots(c, m_users.at(c.userId));
}

// One step of a resume: the window's events from c.resumeFrom on, as many as keep the queue at half its bound. The rest
// follows in the next cycles, once the writer took what waits.
void StreamCore::replayFromWindow(Conn &c, bool orders, bool fills)
{
    const std::deque<wire::OrderEvent> &window = m_follower.window();
    const std::int64_t from = c.resumeFrom;
#ifndef GW_NC_RESUME_ABOVE_ONLY
    const bool repeats = c.resumeRepeats && fills;
#else
    const bool repeats = false;
#endif
    auto it = std::lower_bound(window.begin(), window.end(), repeats ? from : from + 1,
        [](const wire::OrderEvent &e, std::int64_t seq) { return e.eventSeq < seq; });
    for (; it != window.end() && !c.closing; ++it)
    {
        const wire::OrderEvent &e = *it;
        if (e.userId == c.userId)
        {
#ifndef GW_NC_REPLAY_AT_ONCE
            if (c.queuedMessages + c.out->unwrittenMessages() >= std::max<std::int64_t>(1, m_settings.wsQueueMessages / 2) ||
                c.queuedBytes + c.out->unwrittenBytes() >= std::max<std::int64_t>(1, m_settings.wsQueueBytes / 2))
            {
                return; // goes on from c.resumeFrom
            }
#endif
            if (orders && e.eventSeq > from)
            {
                enqueue(c, orderFrame(e), e.orderId); // the order of event N is a state: it is not sent again
            }
            if (fills && isFill(e))
            {
                enqueue(c, fillFrame(e));
            }
        }
        c.resumeFrom = e.eventSeq;
        c.resumeRepeats = false;
    }
    if (c.closing)
    {
        return;
    }
    c.resumePending = false;
    c.resumeRepeats = false;
    c.resumeChannels = 0;
    c.ordersActive = c.ordersActive || orders;
    c.fillsActive = c.fillsActive || fills;
    m_stats.windowResumes.fetch_add(1, std::memory_order_relaxed);
}

void StreamCore::sendResync(Conn &c, ResyncReason reason)
{
    m_stats.resyncs[static_cast<std::size_t>(reason)].fetch_add(1, std::memory_order_relaxed);
    enqueue(c, text(std::string("{\"type\":\"resync\",\"reason\":\"") + nameOf(reason) + "\"}"));
}

void StreamCore::enqueue(Conn &c, Text frame, std::int64_t key)
{
    if (c.closing)
    {
        return;
    }
    const std::int64_t before = c.queuedMessages + c.out->unwrittenMessages();
#ifdef GW_NC_ANON_USER_BOUND
    // test-only control: an anonymous connection is held to the signed-in bound
    const std::int64_t boundMessages = m_settings.wsQueueMessages;
    const std::int64_t boundBytes = m_settings.wsQueueBytes;
#else
    const std::int64_t boundMessages = c.anonymous ? m_settings.anonQueueMessages : m_settings.wsQueueMessages;
    const std::int64_t boundBytes = c.anonymous ? m_settings.anonQueueBytes : m_settings.wsQueueBytes;
#endif
    if (0 != key)
    {
        const auto f = c.orderFrameAt.find(key);
        if (f != c.orderFrameAt.end() && f->second >= c.queueBase)
        {
            Pending &p = c.queue[static_cast<std::size_t>(f->second - c.queueBase)];
            if (!p.dead && p.key == key)
            {
                p.dead = true; // the latest state of this order replaces the queued one, at the tail
                c.queuedMessages--;
                c.queuedBytes -= static_cast<std::int64_t>(p.text->size());
            }
        }
    }
    const std::int64_t bytes = static_cast<std::int64_t>(frame->size());
    c.largestFrameBytes = before > 0 ? std::max(c.largestFrameBytes, bytes) : bytes;
    const bool direct = c.queue.empty() && c.out->offer(frame);
    if (!direct)
    {
        c.queue.push_back(Pending{ std::move(frame), key, false });
        if (0 != key)
        {
            c.orderFrameAt[key] = c.queueBase + c.queue.size() - 1;
        }
        c.queuedMessages++;
        c.queuedBytes += bytes;
    }
    // the bound counts what waits here and what the writer holds unwritten, whichever path the frame took (the
    // writer's handover can hold more than the bound)
    const std::int64_t messages = c.queuedMessages + c.out->unwrittenMessages();
    if (messages > m_stats.queueHighWater.load(std::memory_order_relaxed))
    {
        m_stats.queueHighWater.store(messages, std::memory_order_relaxed);
    }
#ifndef GW_NC_UNBOUNDED_QUEUE
    // The byte test leaves out the largest frame handed over since the connection was last empty: a frame larger than
    // the byte bound on its own (a large snapshot) still goes out, with the frames that follow it inside the bound (it
    // could never be sent otherwise); the bound is on what waits behind it.
    const bool overBytes = c.queuedBytes + c.out->unwrittenBytes() - c.largestFrameBytes > boundBytes;
    if (messages > boundMessages || overBytes)
    {
        m_stats.closedAtBound.fetch_add(1, std::memory_order_relaxed);
        closeConn(c, close_code::RESYNC, "RESYNC");
        return;
    }
    account(c);
    holdTotalBound();
    if (c.closing)
    {
        return;
    }
#else
    (void)before;
    (void)boundMessages;
    (void)boundBytes;
#endif
    if (direct)
    {
        return; // nothing waits here: the queue only holds what the writer cannot take yet
    }
    if (!c.dirty)
    {
        c.dirty = true;
        m_dirty.push_back(c.id);
    }
}

void StreamCore::account(Conn &c)
{
    const std::int64_t held = c.closing ? 0 : c.queuedBytes + c.out->unwrittenBytes() +
        QUEUED_FRAME_OVERHEAD * (c.queuedMessages + c.out->unwrittenMessages());
    m_heldBytes += held - c.heldBytes;
    c.heldBytes = held;
}

// All queues together. The sum is brought up to date only when it seems to be above the bound (the writers have taken
// frames since); the connection that holds the most goes first.
void StreamCore::holdTotalBound()
{
#ifndef GW_NC_NO_TOTAL_BOUND
    if (m_heldBytes <= m_settings.wsQueueTotalBytes)
    {
        return;
    }
    for (auto &[id, other] : m_conns)
    {
        account(other);
    }
    while (m_heldBytes > m_settings.wsQueueTotalBytes)
    {
        Conn *largest = nullptr;
        for (auto &[id, other] : m_conns)
        {
            if (!other.closing && (nullptr == largest || other.heldBytes > largest->heldBytes))
            {
                largest = &other;
            }
        }
        if (nullptr == largest)
        {
            return;
        }
        m_stats.closedAtTotal.fetch_add(1, std::memory_order_relaxed);
        closeConn(*largest, close_code::RESYNC, "RESYNC");
    }
#endif
}

void StreamCore::closeConn(Conn &c, std::uint16_t code, const char *reason)
{
    if (c.closing)
    {
        return;
    }
    c.closing = true;
    c.out->close(code, reason);
    c.queue.clear();
    c.orderFrameAt.clear();
    c.queuedMessages = 0;
    c.queuedBytes = 0;
    account(c);
    m_toRemove.push_back(c.id);
}

void StreamCore::removeConn(std::uint64_t connId, std::int64_t nowNs)
{
    const auto it = m_conns.find(connId);
    if (it == m_conns.end())
    {
        return;
    }
    const std::int64_t userId = it->second.userId;
    m_heldBytes -= it->second.heldBytes;
    m_conns.erase(it);
    const auto u = m_users.find(userId);
    if (u != m_users.end())
    {
        auto &v = u->second.conns;
        v.erase(std::remove(v.begin(), v.end(), connId), v.end());
        if (v.empty())
        {
            u->second.lingerUntilNs = nowNs + m_settings.userLingerMs * MS;
        }
    }
    m_stats.connections.store(static_cast<std::int64_t>(m_conns.size()), std::memory_order_relaxed);
}

int StreamCore::pump()
{
    int work = 0;
    std::vector<std::uint64_t> still;
    for (const std::uint64_t id : m_dirty)
    {
        Conn *c = conn(id);
        if (nullptr == c)
        {
            continue;
        }
        c->dirty = false;
        if (c->closing)
        {
            continue;
        }
        while (!c->queue.empty())
        {
            Pending &p = c->queue.front();
            if (!p.dead)
            {
                if (!c->out->offer(p.text))
                {
                    break;
                }
                c->queuedMessages--;
                c->queuedBytes -= static_cast<std::int64_t>(p.text->size());
                if (0 != p.key)
                {
                    const auto f = c->orderFrameAt.find(p.key);
                    if (f != c->orderFrameAt.end() && f->second == c->queueBase)
                    {
                        c->orderFrameAt.erase(f);
                    }
                }
                work++;
            }
            c->queue.pop_front();
            c->queueBase++;
        }
        if (!c->queue.empty())
        {
            c->dirty = true;
            still.push_back(id);
        }
        else if (c->orderFrameAt.bucket_count() > 64)
        {
            c->orderFrameAt = {}; // a drained queue gives its memory back
        }
    }
    m_dirty.swap(still);
    return work;
}

// ================================================================ queries

bool StreamCore::firstRead(const User &u, WorkKind kind)
{
    for (const std::uint64_t cid : u.conns)
    {
        const Conn *c = conn(cid);
        if (nullptr != c && !c->closing &&
            (WorkKind::SNAPSHOT_PAGE == kind ? c->ordersPending && !c->ordersAgain : c->balancesPending))
        {
            return true;
        }
    }
    return false;
}

void StreamCore::queueRead(User &u, WorkKind kind, bool front)
{
    const bool page = WorkKind::SNAPSHOT_PAGE == kind;
    Waiting &waiting = page ? u.pageRead : u.balanceRead;
    waiting.workId = ++m_workId; // an entry queued before is void
    waiting.first = firstRead(u, kind);
    std::deque<Work> &line = waiting.first ? m_firstReads : m_readsAgain;
    const Work w{ kind, u.id, page ? u.stitchGen : u.balGen, waiting.workId };
    if (front)
    {
        line.push_front(w);
    }
    else
    {
        line.push_back(w);
    }
}

void StreamCore::promoteRead(User &u, WorkKind kind)
{
    const Waiting &waiting = WorkKind::SNAPSHOT_PAGE == kind ? u.pageRead : u.balanceRead;
    if (0 != waiting.workId && !waiting.first && firstRead(u, kind))
    {
        queueRead(u, kind);
    }
}

int StreamCore::schedule(std::int64_t)
{
    int work = 0;
    // snapshot pages before the watermark is known (their span could not be checked), by line
    std::vector<Work> heldFirst;
    std::vector<Work> heldAgain;
    while (!m_firstReads.empty() || !m_readsAgain.empty())
    {
#ifndef GW_NC_NO_RESNAPSHOT_PACING
        if (m_outstandingUserWork >= m_settings.queryBurst)
        {
            break; // the rest wait here, in order, not in the session (whose deadline would expire them)
        }
#endif
        const bool first = m_readsAgain.empty() || (!m_firstReads.empty() && m_firstInARow < FIRST_READS_IN_A_ROW);
        std::deque<Work> &line = first ? m_firstReads : m_readsAgain;
        const Work w = line.front();
        line.pop_front();
        if (WorkKind::SNAPSHOT_PAGE == w.kind && m_follower.watermark() < 0)
        {
            (first ? heldFirst : heldAgain).push_back(w);
            continue;
        }
        const auto it = m_users.find(w.userId);
        if (it == m_users.end())
        {
            continue;
        }
        User &u = it->second;
        Waiting &waiting = WorkKind::SNAPSHOT_PAGE == w.kind ? u.pageRead : u.balanceRead;
        if (waiting.workId != w.id)
        {
            continue; // queued again since
        }
        session::Command command;
        if (WorkKind::SNAPSHOT_PAGE == w.kind)
        {
            if (Cache::STITCHING != u.orders || u.stitchGen != w.gen || u.stitch.pagesDone())
            {
                continue;
            }
            wire::RequestOrderSnapshot q;
            q.userId = u.id;
            q.fromOrderId = u.stitch.nextOrderId();
            command = q;
        }
        else
        {
            if (Bal::LOADING != u.bal || u.balGen != w.gen)
            {
                continue;
            }
            wire::RequestUserBalances q;
            q.userId = u.id;
            command = q;
        }
        const session::SubmitResult r = m_queries.submit(std::move(command));
        if (!r.accepted)
        {
            line.push_front(w); // the session's table is full: next cycle
            break;
        }
        waiting.workId = 0;
        m_firstInARow = first && !m_readsAgain.empty() ? m_firstInARow + 1 : 0;
        (WorkKind::SNAPSHOT_PAGE == w.kind ? m_stats.snapshotQueries : m_stats.balanceQueries)
            .fetch_add(1, std::memory_order_relaxed);
        m_outstanding.emplace(r.ticket, w);
        m_outstandingUserWork++;
        work++;
    }
    // back at the front, in their order
    m_firstReads.insert(m_firstReads.begin(), heldFirst.begin(), heldFirst.end());
    m_readsAgain.insert(m_readsAgain.begin(), heldAgain.begin(), heldAgain.end());
    return work;
}

// ================================================================ the duty cycle

int StreamCore::doWork(std::int64_t nowNs)
{
    // the replay of an open gap, the backfill of a resume, the head probe
    int work = m_follower.doWork(nowNs);
    // the watermark to every connection that follows the event stream
#ifndef GW_NC_NO_HEARTBEAT
    if (m_follower.watermark() >= 0 &&
        (m_lastHeartbeatNs < 0 || nowNs - m_lastHeartbeatNs >= m_settings.heartbeatMs * MS))
    {
        m_lastHeartbeatNs = nowNs;
        const Text beat = text("{\"type\":\"heartbeat\",\"eventSeq\":" + std::to_string(m_follower.watermark()) + "}");
        for (auto &[id, c] : m_conns)
        {
            if ((c.ordersActive || c.fillsActive) && !c.resumePending)
            {
                enqueue(c, beat);
            }
        }
    }
#endif
    // resumes waiting for the gap to close, the watermark to pass them, or a backfill round
    if (!gapOpen())
    {
        for (auto &[id, c] : m_conns)
        {
            if (c.resumePending)
            {
                processResume(c, nowNs);
            }
        }
    }
#ifdef GW_NC_BALANCE_REPLY_LAST
    for (auto &[id, u] : m_users)
    {
        if (u.heldReply)
        {
            const session::BalancesReply held = *u.heldReply;
            onBalancesReply(u, held);
        }
    }
#endif
    work += schedule(nowNs);
    // closed sockets, expired lingers
    if (m_lastSweepNs < 0 || nowNs - m_lastSweepNs >= SWEEP_NS)
    {
        m_lastSweepNs = nowNs;
        for (auto &[id, c] : m_conns)
        {
            if (!c.closing && c.out->closed())
            {
                c.closing = true;
                m_toRemove.push_back(id);
            }
            account(c);
        }
        m_stats.queuedTotalBytes.store(m_heldBytes, std::memory_order_relaxed);
        std::vector<std::int64_t> expired;
        std::int64_t cached = 0;
        for (const auto &[id, u] : m_users)
        {
            if (u.conns.empty() && u.lingerUntilNs >= 0 && nowNs - u.lingerUntilNs >= 0)
            {
                expired.push_back(id);
            }
            cached += (Cache::READY == u.orders || Bal::READY == u.bal) ? 1 : 0;
        }
        for (const std::int64_t id : expired)
        {
            dropUser(id);
        }
        m_stats.usersCached.store(cached, std::memory_order_relaxed);
        m_stats.users.store(static_cast<std::int64_t>(m_users.size()), std::memory_order_relaxed);
    }
    for (const std::uint64_t id : m_toRemove)
    {
        removeConn(id, nowNs);
    }
    m_toRemove.clear();
    work += pump();
    m_follower.publishStats();
    return work;
}

// ================================================================ frames

Text StreamCore::orderFrame(const wire::OrderEvent &e) const
{
    return text("{\"type\":\"order\",\"eventSeq\":" + std::to_string(e.eventSeq) + ",\"event\":" +
        api::quote(rest::nameOf(e.eventKind)) + ",\"order\":" + rest::orderJson(e) + "}");
}

Text StreamCore::fillFrame(const wire::OrderEvent &e) const
{
    return text("{\"type\":\"fill\",\"eventSeq\":" + std::to_string(e.eventSeq) + ",\"fill\":" + rest::fillJson(e) + "}");
}

}}}
