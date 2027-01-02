// The order, balance, market, status and treasury routes in process (T0): the real HttpServer and GatewayApi on
// loopback, the core replaced by a small in-memory core (FakeCore) answering from a pool thread as the duty bridge's
// completion thread would, with hooks that answer one command with any outcome (504, 503, a reject, a re-offered
// reply). Every row of the status table through a route, the cancel re-offer rule, bulk cancel, the read cache, the
// query budget and gate answers, and the treasury lane on and off with its caps and the register funding id.
#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstring>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <thread>
#include <tuple>

#include <unistd.h>

#include <boost/json.hpp>

#include "CapturedStderr.h"
#include "Check.h"
#include "HttpClient.h"
#include "MemoryStore.h"
#include "StubHistory.h"
#include "gateway/common/HttpServer.h"
#include "gateway/common/Rest.h"
#include "GatewayApi.h"

using namespace openexchange::gateway;
using gwtest::httpCall;
using gwtest::HttpResult;
using gwtest::MemoryStore;
using gwtest::StubHistory;
namespace json = boost::json;
namespace money = wire::money;

namespace {

using Headers = std::vector<std::pair<std::string, std::string>>;
constexpr std::int64_t FP = 100'000'000;
const char *KEY_A = "11111111-2222-4333-8444-555555555555";

// A small core: orders by id with their owner and open flag, stored create and money decisions by (user, key),
// balances. `hook` answers a command before the model does (nullopt: the model answers).
struct FakeCore
{
    std::mutex mutex;
    std::int64_t nextOrderId = 1000;
    struct Order
    {
        std::int64_t userId = 0;
        bool open = true;
        wire::CreateOrder create;
    };
    std::map<std::int64_t, Order> orders;
    std::map<std::tuple<std::int64_t, std::int64_t, std::int64_t>, std::int64_t> createKeys; // -> orderId
    std::map<std::tuple<std::int64_t, std::int64_t, std::int64_t>, std::int64_t> moneyKeys;  // -> amount
    std::map<std::pair<std::int64_t, std::int32_t>, std::int64_t> available;
    std::vector<session::Command> seen;
    int pageSize = 2;
    std::int64_t foreignRowUser = 0; // non-zero: every snapshot page also carries an order of this user (a defect)
    std::atomic<int> applied{ 0 };
    std::function<std::optional<session::Outcome>(const session::Command &)> hook;

    session::Outcome answer(const session::Command &c)
    {
        std::lock_guard<std::mutex> lock(mutex);
        seen.push_back(c);
        if (hook)
        {
            if (auto o = hook(c))
            {
                return *o;
            }
        }
        return model(c);
    }

    session::Outcome model(const session::Command &c)
    {
        session::Outcome o;
        o.templateId = session::templateOf(c);
        o.offers = 1;
        if (const auto *x = std::get_if<wire::CreateOrder>(&c))
        {
            const auto key = std::make_tuple(x->userId, x->requestIdHigh, x->requestIdLow);
            wire::OrderAck ack;
            ack.marketId = x->marketId;
            ack.userId = x->userId;
            ack.holdAssetId = 2;
            ack.holdAmount = x->price / FP * x->quantity;
            ack.acceptedAtUs = 1'800'000'000'000'999; // the API answers it as is (epoch microseconds)
            const auto found = createKeys.find(key);
            if (found != createKeys.end())
            {
                ack.orderId = found->second;
                ack.duplicate = true;
            }
            else
            {
                ack.orderId = ++nextOrderId;
                orders[ack.orderId] = Order{ x->userId, true, *x };
                createKeys[key] = ack.orderId;
                applied++;
            }
            ack.status = money::OrderStatus::PENDING_NEW;
            ack.eventSeq = ack.orderId * 10;
            o.reply = ack;
        }
        else if (const auto *x = std::get_if<wire::CancelOrder>(&c))
        {
            const auto it = orders.find(x->orderId);
            if (it == orders.end() || it->second.userId != x->userId || !it->second.open)
            {
                wire::OrderReject r;
                r.refTemplateId = wire::tid::CANCEL_ORDER;
                r.reason = it == orders.end() ? money::CoreRejectReason::UNKNOWN_ORDER
                    : it->second.userId != x->userId ? money::CoreRejectReason::NOT_OWNER : money::CoreRejectReason::NOT_OPEN;
                o.reply = r;
            }
            else
            {
                it->second.open = false;
                wire::OrderAck ack;
                ack.orderId = x->orderId;
                ack.status = money::OrderStatus::PENDING_CANCEL;
                o.reply = ack;
            }
        }
        else if (const auto *x = std::get_if<wire::AmendOrder>(&c))
        {
            wire::OrderAck ack;
            ack.orderId = x->orderId;
            ack.status = money::OrderStatus::PENDING_REPLACE;
            o.reply = ack;
        }
        else if (const auto *x = std::get_if<wire::RequestOrderSnapshot>(&c))
        {
            session::SnapshotReply page;
            std::int64_t last = 0;
            bool more = false;
            for (const auto &[id, order] : orders)
            {
                if (id <= x->fromOrderId || order.userId != x->userId || !order.open)
                {
                    continue;
                }
                if (static_cast<int>(page.entries.size()) == pageSize)
                {
                    more = true;
                    break;
                }
                wire::OrderSnapshotEntry e;
                e.orderId = id;
                e.userId = order.userId;
                e.marketId = order.create.marketId;
                e.status = money::OrderStatus::NEW;
                e.side = order.create.side;
                e.orderType = order.create.orderType;
                e.timeInForce = order.create.timeInForce;
                e.price = order.create.price;
                e.quantity = order.create.quantity;
                e.remainingQty = order.create.quantity;
                e.holdAssetId = 2;
                e.holdAmount = 5;
                page.entries.push_back(e);
                last = id;
            }
            if (0 != foreignRowUser)
            {
                wire::OrderSnapshotEntry f;
                f.orderId = 999'999;
                f.userId = foreignRowUser;
                f.marketId = 1;
                f.status = money::OrderStatus::NEW;
                f.side = money::Side::BUY;
                f.orderType = money::OrderType::LIMIT;
                f.timeInForce = money::TimeInForce::GTC;
                f.price = FP;
                f.quantity = FP;
                f.remainingQty = FP;
                page.entries.push_back(f);
            }
            page.end.entryCount = static_cast<std::int32_t>(page.entries.size());
            page.end.nextOrderId = more ? last : 0;
            page.end.asOfLogPosition = 4096 + static_cast<std::int64_t>(seen.size());
            o.reply = page;
        }
        else if (const auto *x = std::get_if<wire::RequestUserBalances>(&c))
        {
            session::BalancesReply b;
            b.head.userId = x->userId;
            b.head.asOfLogPosition = 777;
            for (const auto &[k, v] : available)
            {
                if (k.first == x->userId)
                {
                    b.lines.push_back(wire::BalanceLine{ k.second, v, 3 * FP });
                    b.head.known = true;
                }
            }
            o.reply = b;
        }
        else if (const auto *x = std::get_if<session::Deposit>(&c))
        {
            const wire::MoneyCommand &m = x->command;
            const auto key = std::make_tuple(m.userId, m.requestIdHigh, m.requestIdLow);
            wire::MoneyAck ack{ 0, m.userId, m.assetId, m.amount, 0, false };
            if (moneyKeys.count(key))
            {
                ack.duplicate = true;
            }
            else
            {
                moneyKeys[key] = m.amount;
                available[{ m.userId, m.assetId }] += m.amount;
                applied++;
            }
            ack.newAvailable = available[{ m.userId, m.assetId }];
            o.reply = session::DepositAckReply{ ack };
        }
        else if (const auto *x = std::get_if<session::Withdraw>(&c))
        {
            const wire::MoneyCommand &m = x->command;
            if (available[{ m.userId, m.assetId }] < m.amount)
            {
                wire::WithdrawReject r;
                r.reason = money::RejectReason::INSUFFICIENT_FUNDS;
                o.reply = r;
            }
            else
            {
                available[{ m.userId, m.assetId }] -= m.amount;
                o.reply = session::WithdrawAckReply{ wire::MoneyAck{ 0, m.userId, m.assetId, m.amount,
                    available[{ m.userId, m.assetId }], false } };
            }
        }
        return o;
    }

    std::size_t count(std::uint16_t templateId)
    {
        std::lock_guard<std::mutex> lock(mutex);
        std::size_t n = 0;
        for (const auto &c : seen)
        {
            n += session::templateOf(c) == templateId ? 1 : 0;
        }
        return n;
    }
};

std::shared_ptr<const session::CoreConfig> makeConfig(money::GateState::Value global = money::GateState::OPEN)
{
    auto c = std::make_shared<session::CoreConfig>();
    c->reported = true;
    c->head.configVersion = 3;
    c->head.behaviorVersion = 4;
    c->head.orderRequestTtlMs = 60'000;
    c->head.moneyRequestTtlMs = 900'000;
    wire::MarketConfig m;
    m.marketId = 1;
    std::memcpy(m.symbol.data(), "BTC-USD", 7);
    m.baseAssetId = 1;
    m.quoteAssetId = 2;
    m.tickSize = FP / 100;
    m.lotSize = FP / 1000;
    m.minPrice = FP;
    m.maxPrice = 1'000'000 * FP;
    m.minQuantity = FP / 1000;
    m.maxQuantity = 1000 * FP;
    m.minNotional = FP;
    m.maxNotional = 10'000'000 * FP;
    c->markets.push_back(m);
    wire::AssetConfig btc;
    btc.assetId = 1;
    std::memcpy(btc.code.data(), "BTC", 3);
    btc.scale = 8;
    wire::AssetConfig usd;
    usd.assetId = 2;
    std::memcpy(usd.code.data(), "USD", 3);
    usd.scale = 2;
    c->assets = { btc, usd };
    c->global.state = global;
    c->global.logPosition = 10;
    if (money::GateState::SUSPENDED == global)
    {
        c->global.reasons = 1u; // ADMIN
    }
    session::GateView g;
    g.state = money::GateState::OPEN;
    g.logPosition = 10;
    g.circuitBreaker = true;
    g.haltedBy = money::HaltedBy::OPERATOR;
    c->marketGates.push_back(g);
    return c;
}

struct Rig
{
    GatewaySettings g;
    MemoryStore store;
    FakeCore core;
    std::unique_ptr<WorkPool> storePool;
    std::unique_ptr<WorkPool> hashPool;
    std::unique_ptr<WorkPool> corePool;
    StubHistory *history = nullptr; // set before start(): history reads through this store
    int historyThreads = 2;
    std::size_t historyQueue = 64;
    std::unique_ptr<WorkPool> historyPool;
    StubHistory *money = nullptr; // set before start(): balance movements through this store (the money database)
    std::unique_ptr<WorkPool> moneyPool;
    std::unique_ptr<Authenticator> auth;
    std::unique_ptr<GatewayApi> api;
    std::unique_ptr<HttpServer> server;
    std::atomic<bool> ringFull{ false };
    bool treasury = false;
    std::mutex configMutex;
    std::shared_ptr<const session::CoreConfig> config = makeConfig();
    std::uint16_t port = 0;

    Rig()
    {
        g.common.authModes = auth_mode::DEV | auth_mode::DEMO;
        g.common.allowDevAuth = true;
        g.common.ioThreads = 2;
        g.pbkdf2Iterations = 1000;
        for (Rate *r : { &g.registerRate, &g.loginRate, &g.authSourceRate, &g.tokenLookupRate })
        {
            *r = Rate{ 1000, 1000, "1000/s" };
        }
        g.registerBurst = g.loginBurst = g.authSourceBurst = g.tokenLookupBurst = 1000;
        g.tokenLookupInflight = 32;
        g.principalRate = Rate{ 1000, 1000, "1000/s" };
        g.principalBurst = 1000;
        g.queryMinIntervalMs = 250;
        g.faucetRate = Rate{ 1000, 1000, "1000/s" };
        g.faucetBurst = 1000;
        g.faucetMaxAmount = { FaucetCap{ 1, "2" }, FaucetCap{ 2, "10000" } };
    }

    void setConfig(std::shared_ptr<const session::CoreConfig> c)
    {
        std::lock_guard<std::mutex> l(configMutex);
        config = std::move(c);
    }

    void start()
    {
        storePool = std::make_unique<WorkPool>("gw-pg-auth", 2, 64);
        hashPool = std::make_unique<WorkPool>("gw-hash", 1, 32);
        corePool = std::make_unique<WorkPool>("t-core", 1, 4096);
        AuthenticatorSettings as;
        as.modes = g.common.authModes;
        as.unknownLookupInflight = g.tokenLookupInflight;
        AuthMaterial keys;
        if (g.fundedDemo || g.manualDemoTransfers)
        {
            as.modes |= auth_mode::API_KEY;
            for (const std::int64_t id : { 900000, 900001, 900050, 900051, 900070, 900071, 900640, 900641, 900998, 900999, 901000 })
            {
                keys.apiKeys.add("sim-test-key-" + std::to_string(id), id);
            }
        }
        auth = std::make_unique<Authenticator>(as, std::move(keys), &store, storePool.get());
        ApiDeps d;
        d.settings = &g;
        d.auth = auth.get();
        d.store = &store;
        d.storePool = storePool.get();
        d.hashPool = hashPool.get();
        if (nullptr != history)
        {
            historyPool = std::make_unique<WorkPool>("gw-pg-hist", historyThreads, historyQueue);
            d.history = history;
            d.historyPool = historyPool.get();
        }
        if (nullptr != money)
        {
            moneyPool = std::make_unique<WorkPool>("gw-pg-money", 1, 64);
            d.money = money;
            d.moneyPool = moneyPool.get();
        }
        auto asker = [this](session::Command c, std::function<void(const session::Outcome &)> done) {
            if (ringFull.load())
            {
                return false;
            }
            return corePool->trySubmit([this, c, done](int) { done(core.answer(c)); });
        };
        d.askCore = asker;
        if (treasury)
        {
            d.askTreasury = asker;
        }
        d.config = [this] {
            std::lock_guard<std::mutex> l(configMutex);
            return config;
        };
        d.registered = [] { return true; };
        api = std::make_unique<GatewayApi>(std::move(d));
        HttpServerSettings hs;
        hs.host = "127.0.0.1";
        hs.ioThreads = 2;
        server = std::make_unique<HttpServer>(hs, [this](std::shared_ptr<HttpExchange> ex) { api->handle(std::move(ex)); });
        std::string error;
        CHECK_MSG(server->bind(error), error);
        storePool->start();
        hashPool->start();
        corePool->start();
        if (historyPool)
        {
            historyPool->start();
        }
        if (moneyPool)
        {
            moneyPool->start();
        }
        server->start();
        port = server->boundPort();
    }

    ~Rig()
    {
        if (api)
        {
            api->stopFunding();
        }
        if (server)
        {
            if (nullptr != history)
            {
                history->hold(false);
            }
            server->stop(5000);
            if (nullptr != money)
            {
                money->hold(false);
            }
            if (historyPool)
            {
                historyPool->stop(5000);
            }
            if (moneyPool)
            {
                moneyPool->stop(5000);
            }
            corePool->stop(5000);
            hashPool->stop(5000);
            storePool->stop(5000);
        }
    }

    HttpResult call(const std::string &method, const std::string &target, const std::string &body = "",
        const Headers &headers = {})
    {
        return httpCall(port, method, target, body, headers);
    }
};

session::Outcome depositRefused(money::RejectReason::Value reason)
{
    wire::DepositReject d;
    d.reason = reason;
    session::Outcome o;
    o.templateId = wire::tid::DEPOSIT;
    o.reply = d;
    return o;
}

template <typename F>
bool eventually(F f, std::int64_t ms = 8000)
{
    const auto until = std::chrono::steady_clock::now() + std::chrono::milliseconds(ms);
    while (!f())
    {
        if (std::chrono::steady_clock::now() > until)
        {
            return false;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    return true;
}

Headers as(std::int64_t user, const char *key = nullptr)
{
    Headers h = { { "Authorization", "Bearer dev:" + std::to_string(user) } };
    if (nullptr != key)
    {
        h.emplace_back("Idempotency-Key", key);
    }
    return h;
}

json::object body(const HttpResult &r)
{
    boost::system::error_code ec;
    json::value v = json::parse(r.body, ec);
    return !ec && v.is_object() ? v.as_object() : json::object{};
}

std::string str(const json::object &o, const char *key)
{
    const json::value *v = o.if_contains(key);
    return nullptr == v ? "<missing>" : v->is_string() ? std::string(v->as_string()) : json::serialize(*v);
}

std::string what(const HttpResult &r)
{
    return std::to_string(r.status) + " " + r.body + r.error;
}

const std::string LIMIT_BUY = R"({"marketId":"1","side":"BUY","type":"LIMIT","timeInForce":"GTC","price":"100","quantity":"0.5"})";

session::Outcome rejectOf(money::CoreRejectReason::Value reason, std::uint16_t templateId, std::uint32_t offers = 1)
{
    session::Outcome o;
    o.templateId = templateId;
    o.offers = offers;
    wire::OrderReject r;
    r.reason = reason;
    r.refTemplateId = templateId;
    o.reply = r;
    return o;
}

session::Outcome kindOf(session::OutcomeKind kind, std::uint32_t offers = 1)
{
    session::Outcome o;
    o.kind = kind;
    o.offers = offers;
    return o;
}

}

TEST(routes_markets_and_status)
{
    Rig rig;
    rig.setConfig(std::make_shared<const session::CoreConfig>());
    rig.start();
    HttpResult r = rig.call("GET", "/api/v2/markets");
    CHECK_MSG(503 == r.status && str(body(r), "code") == "CORE_UNAVAILABLE" && r.headers.count("retry-after"), what(r));
    r = rig.call("GET", "/api/v2/status");
    CHECK_MSG(200 == r.status && str(body(r), "ready") == "false" && str(body(r), "admission") == "[]", what(r));
    rig.setConfig(makeConfig());
    r = rig.call("GET", "/api/v2/markets");
    json::object b = body(r);
    CHECK_MSG(200 == r.status && str(b, "configVersion") == "3", what(r));
    const json::object m = b.at("markets").as_array().at(0).as_object();
    CHECK(str(m, "marketId") == "1" && str(m, "symbol") == "BTC-USD" && str(m, "baseAsset") == "BTC" &&
        str(m, "quoteAsset") == "USD" && str(m, "tickSize") == "0.01" && str(m, "lotSize") == "0.001" &&
        str(m, "minNotional") == "1" && str(m, "maxQuantity") == "1000");
    CHECK(b.at("assets").as_array().size() == 2 && str(b.at("assets").as_array().at(1).as_object(), "scale") == "2");
    r = rig.call("GET", "/api/v2/status");
    b = body(r);
    CHECK_MSG(200 == r.status && str(b, "ready") == "true" && str(b, "behaviorVersion") == "4" &&
            str(b, "idempotencyWindowMs") == "60000" && str(b, "moneyIdempotencyWindowMs") == "900000", what(r));
    const json::array adm = b.at("admission").as_array();
    CHECK(adm.size() == 2 && str(adm.at(0).as_object(), "marketId") == "0" && str(adm.at(0).as_object(), "gate") == "OPEN");
    CHECK(str(adm.at(1).as_object(), "circuitBreaker") == "true");
    CHECK(str(adm.at(0).as_object(), "haltedBy") == "NONE");
    // who halted a market
    for (const auto &[who, text] : std::initializer_list<std::pair<money::HaltedBy::Value, const char *>>{
             { money::HaltedBy::OPERATOR, "\"haltedBy\":\"OPERATOR\"" }, { money::HaltedBy::AUTOMATIC, "\"haltedBy\":\"AUTOMATIC\"" } })
    {
        auto halted = std::make_shared<session::CoreConfig>(*makeConfig());
        halted->marketGates[0].haltedBy = who;
        rig.setConfig(halted);
        r = rig.call("GET", "/api/v2/status");
        CHECK_MSG(r.body.find(std::string("\"circuitBreaker\":true,") + text + "}") != std::string::npos, what(r));
    }
    // the reasons of the start check and of a core or a matching engine that is behind
    for (const auto &[bit, text] : std::initializer_list<std::pair<money::GateReason::Value, const char *>>{
             { money::GateReason::START_CHECK, "START_CHECK" }, { money::GateReason::CORE_BEHIND, "CORE_BEHIND" },
             { money::GateReason::MATCH_BEHIND, "MATCH_BEHIND" }, { money::GateReason::NO_MATCHING, "NO_MATCHING" },
             { money::GateReason::EXCHANGE_HELD, "EXCHANGE_PAUSED" },
             { money::GateReason::EXCHANGE_SEALED, "EXCHANGE_CLOSED" }, { money::GateReason::CANCELS_ONLY, "CANCELS_ONLY" },
             { static_cast<money::GateReason::Value>(31), "OTHER" } })
    {
        auto closed = std::make_shared<session::CoreConfig>(*makeConfig(money::GateState::SUSPENDED));
        closed->global.reasons = 1u << bit;
        rig.setConfig(closed);
        r = rig.call("GET", "/api/v2/status");
        CHECK_MSG(str(body(r), "ready") == "false" && r.body.find(std::string("\"reasons\":[\"") + text + "\"]") != std::string::npos,
            what(r));
    }
    // gate SUSPENDED: status says so, with its reasons, and ready is false
    rig.setConfig(makeConfig(money::GateState::SUSPENDED));
    r = rig.call("GET", "/api/v2/status");
    b = body(r);
    CHECK_MSG(str(b, "ready") == "false" && str(b.at("admission").as_array().at(0).as_object(), "gate") == "SUSPENDED" &&
            str(b.at("admission").as_array().at(0).as_object(), "reasons") == R"(["ADMIN"])", what(r));
    r = rig.call("GET", "/api/v2/markets?symbol=BTC");
    CHECK_MSG(400 == r.status && str(body(r), "code") == "VALIDATION", what(r));
}

TEST(routes_create_and_idempotent_retry)
{
    Rig rig;
    rig.start();
    HttpResult r = rig.call("POST", "/api/v2/orders", LIMIT_BUY, as(7, KEY_A));
    json::object b = body(r);
    CHECK_MSG(201 == r.status && str(b, "duplicate") == "false" && str(b, "status") == "PENDING_NEW" &&
            str(b, "marketId") == "1" && str(b, "orderId") == "1001" && str(b, "eventSeq") == "10010" &&
            str(b.at("hold").as_object(), "assetId") == "2" && str(b.at("hold").as_object(), "amount") == "50", what(r));
    {
        std::lock_guard<std::mutex> l(rig.core.mutex);
        const auto &c = std::get<wire::CreateOrder>(rig.core.seen.back());
        CHECK(7 == c.userId && 0x1111111122224333LL == c.requestIdHigh && 1 == c.marketId && 100 * FP == c.price &&
            FP / 2 == c.quantity && money::TimeInForce::GTC == c.timeInForce);
    }
    // the same key again: 200 duplicate with the same orderId, one order in the core
    r = rig.call("POST", "/api/v2/orders", LIMIT_BUY, as(7, KEY_A));
    b = body(r);
    CHECK_MSG(200 == r.status && str(b, "duplicate") == "true" && str(b, "orderId") == "1001", what(r));
    CHECK(1 == rig.core.applied.load());
    // a text key is the first 16 bytes of its SHA-256; another user with the same key is another request
    r = rig.call("POST", "/api/v2/orders", LIMIT_BUY, as(8, KEY_A));
    CHECK_MSG(201 == r.status && str(body(r), "orderId") == "1002", what(r));
    r = rig.call("POST", "/api/v2/orders", LIMIT_BUY, as(8, "client-retry-1"));
    CHECK_MSG(201 == r.status, what(r));
}

TEST(routes_create_shape_refusals)
{
    Rig rig;
    rig.start();
    struct Case
    {
        std::string body;
        const char *key;
        const char *code;
        const char *needle;
    };
    const std::vector<Case> cases = {
        { LIMIT_BUY, nullptr, "MISSING_IDEMPOTENCY_KEY", "Idempotency-Key" },
        { LIMIT_BUY, "00000000-0000-0000-0000-000000000000", "VALIDATION", "nil UUID" },
        { LIMIT_BUY, "has space", "VALIDATION", "visible ASCII" },
        { R"({"marketId":"1","side":"BUY","orderType":"LIMIT","timeInForce":"GTC","price":"1","quantity":"1"})", KEY_A,
            "VALIDATION", "orderType" },
        { R"({"marketId":"1","side":"BUY","type":"LIMIT","timeInForce":"GTC","price":"1","quantity":"1","userId":"9"})",
            KEY_A, "VALIDATION", "userId" },
        { R"({"marketId":"1","side":"BUY","type":"LIMIT","price":"1","quantity":"1"})", KEY_A, "VALIDATION", "timeInForce" },
        { R"({"marketId":"1","side":"BUY","type":"LIMIT","timeInForce":"GTC","price":100,"quantity":"1"})", KEY_A,
            "VALIDATION", "price" },
        { R"({"marketId":"1","side":"BUY","type":"LIMIT","timeInForce":"GTC","price":"1.000000001","quantity":"1"})",
            KEY_A, "VALIDATION", "price" },
        { R"({"marketId":"1","side":"BUY","type":"LIMIT","timeInForce":"GTC","price":"1e2","quantity":"1"})", KEY_A,
            "VALIDATION", "price" },
        { R"({"marketId":"1","side":"BUY","type":"LIMIT","timeInForce":"GTC","price":"99999999999","quantity":"1"})",
            KEY_A, "VALIDATION", "price" },
        { R"({"marketId":"1","side":"BUY","type":"LIMIT","timeInForce":"GTD","price":"1","quantity":"1"})", KEY_A,
            "VALIDATION", "expiresAt" },
        // not an int64 integer, or a sent 0 (the wire's "absent"): refused by the reader, whatever the time in force
        { R"({"marketId":"1","side":"BUY","type":"LIMIT","timeInForce":"GTC","price":"1","quantity":"1",)"
          R"("expiresAt":0})", KEY_A, "VALIDATION", "must be an integer of epoch microseconds" },
        { R"({"marketId":"1","side":"BUY","type":"LIMIT","timeInForce":"GTD","price":"1","quantity":"1",)"
          R"("expiresAt":9223372036854775808})", KEY_A, "VALIDATION", "expiresAt" },
        { R"({"marketId":"1","side":"BUY","type":"LIMIT","timeInForce":"GTD","price":"1","quantity":"1",)"
          R"("expiresAt":0})", KEY_A, "VALIDATION", "expiresAt" },
        { R"({"marketId":"1","side":"BUY","type":"LIMIT","timeInForce":"GTD","price":"1","quantity":"1",)"
          R"("expiresAt":-1})", KEY_A, "VALIDATION", "between 1000000000000000 and 9007199254740991" },
        { R"({"marketId":"1","side":"BUY","type":"LIMIT","timeInForce":"GTD","price":"1","quantity":"1",)"
          R"("expiresAt":1.9e15})", KEY_A, "VALIDATION", "expiresAt" },
        // outside [10^15, 2^53 - 1]: seconds or milliseconds below, nanoseconds above; one rule (createShapeProblem)
        { R"({"marketId":"1","side":"BUY","type":"LIMIT","timeInForce":"GTD","price":"1","quantity":"1",)"
          R"("expiresAt":1700000000000})", KEY_A, "VALIDATION", "expiresAt must be epoch microseconds between" },
        { R"({"marketId":"1","side":"BUY","type":"LIMIT","timeInForce":"GTD","price":"1","quantity":"1",)"
          R"("expiresAt":999999999999999})", KEY_A, "VALIDATION", "expiresAt must be epoch microseconds between" },
        { R"({"marketId":"1","side":"BUY","type":"LIMIT","timeInForce":"GTD","price":"1","quantity":"1",)"
          R"("expiresAt":9007199254740992})", KEY_A, "VALIDATION", "expiresAt must be epoch microseconds between" },
        { R"({"marketId":"1","side":"BUY","type":"LIMIT","timeInForce":"GTD","price":"1","quantity":"1",)"
          R"("expiresAt":1700000000000000000})", KEY_A, "VALIDATION", "expiresAt must be epoch microseconds between" },
        { R"({"marketId":"1","side":"HOLD","type":"LIMIT","timeInForce":"GTC","price":"1","quantity":"1"})", KEY_A,
            "VALIDATION", "side" },
        { R"({"marketId":1,"side":"BUY","type":"LIMIT","timeInForce":"GTC","price":"1","quantity":"1"})", KEY_A,
            "VALIDATION", "marketId" },
        { R"({"marketId":"1","side":"BUY","type":"MARKET","timeInForce":"IOC","price":"1","quantity":"1"})", KEY_A,
            "VALIDATION", "price" },
        { R"({"marketId":"1","side":"BUY","type":"LIMIT","timeInForce":"GTC","price":"1","quantity":"1","clientOrderId":"abc"})",
            KEY_A, "VALIDATION", "clientOrderId" },
    };
    for (const Case &c : cases)
    {
        const HttpResult r = rig.call("POST", "/api/v2/orders", c.body, as(7, c.key));
        CHECK_MSG(400 == r.status && str(body(r), "code") == c.code && r.body.find(c.needle) != std::string::npos &&
                str(body(r), "keyFinal") == "false", c.body + " -> " + what(r));
    }
    CHECK(rig.core.seen.empty()); // nothing reached the core
    HttpResult r = rig.call("POST", "/api/v2/orders", LIMIT_BUY, { { "Idempotency-Key", KEY_A } });
    CHECK_MSG(401 == r.status, what(r));
    // a GTD order with its expiry (epoch microseconds, passed through unchanged) and a clientOrderId travel as given
    r = rig.call("POST", "/api/v2/orders", R"({"marketId":"1","side":"SELL","type":"LIMIT","timeInForce":"GTD","price":"1",)"
        R"("quantity":"1","expiresAt":1900000000000123,"clientOrderId":"0fa1b2c3-d4e5-4f60-8172-93a4b5c6d7e8"})", as(7, KEY_A));
    CHECK_MSG(201 == r.status, what(r));
    // acceptedAt is the core's epoch microseconds as is, not rounded to milliseconds
    CHECK_MSG(1'800'000'000'000'999 == body(r).at("acceptedAt").as_int64(), what(r));
    std::lock_guard<std::mutex> l(rig.core.mutex);
    const auto &c = std::get<wire::CreateOrder>(rig.core.seen.back());
    CHECK(1'900'000'000'000'123 == c.expiresAtUs && 0x0fa1b2c3d4e54f60LL == c.clientOrderIdHigh && money::Side::SELL == c.side);
}

// The bounds the API accepts, 10^15 (2001-09-09) and 2^53 - 1 epoch microseconds, are taken as is.
TEST(routes_create_expires_at_bounds)
{
    Rig rig;
    rig.start();
    const char *keys[] = { KEY_A, "22222222-3333-4444-8555-666666666666" };
    const std::int64_t bounds[] = { 1'000'000'000'000'000, 9'007'199'254'740'991 };
    for (int i = 0; i < 2; ++i)
    {
        const HttpResult r = rig.call("POST", "/api/v2/orders", R"({"marketId":"1","side":"SELL","type":"LIMIT",)"
            R"("timeInForce":"GTD","price":"1","quantity":"1","expiresAt":)" + std::to_string(bounds[i]) + "}",
            as(7, keys[i]));
        CHECK_MSG(201 == r.status, what(r));
        std::lock_guard<std::mutex> l(rig.core.mutex);
        CHECK(!rig.core.seen.empty() && bounds[i] == std::get<wire::CreateOrder>(rig.core.seen.back()).expiresAtUs);
    }
}

// Every reject reason through POST /orders: the status, code, reason and keyFinal of the table, Retry-After where set.
TEST(routes_reject_table_through_create)
{
    Rig rig;
    std::atomic<int> reason{ 0 };
    rig.core.hook = [&reason](const session::Command &c) -> std::optional<session::Outcome> {
        return rejectOf(static_cast<money::CoreRejectReason::Value>(reason.load()), session::templateOf(c));
    };
    rig.start();
    using R = money::CoreRejectReason;
    for (const R::Value v : { R::EXCHANGE_HELD, R::EXCHANGE_SEALED, static_cast<R::Value>(200), R::START_CHECK,
             R::CORE_BEHIND, R::MATCH_BEHIND, R::NO_MATCHING, R::INSUFFICIENT_FUNDS, R::GATE_CLOSED, R::CIRCUIT_BREAKER, R::RATE_LIMIT,
             R::TOO_MANY_PENDING_REQUESTS, R::PRICE_OFF_TICK, R::UNKNOWN_MARKET, R::REQUEST_ID_PAYLOAD_MISMATCH,
             R::UNSUPPORTED_TIF, R::INVALID, R::UNAUTHORIZED_CLASS, R::HOLD_FAULT, R::ME_REJECTED })
    {
        reason = v;
        const rest::Mapping m = rest::mapOrderReject(v, wire::tid::CREATE_ORDER);
        const HttpResult r = rig.call("POST", "/api/v2/orders", LIMIT_BUY, as(7, KEY_A));
        const json::object b = body(r);
        CHECK_MSG(static_cast<int>(m.status) == r.status && str(b, "code") == m.code && str(b, "reason") == rest::reasonName(v) &&
                str(b, "keyFinal") == (m.keyFinal ? "true" : "false") && (m.retryAfterMs >= 0) == (r.headers.count("retry-after") > 0),
            wire::logName(v) + " -> " + what(r));
    }
    // gate SUSPENDED: a create is 503 ADMISSION_CLOSED, keyFinal false, with Retry-After
    reason = R::GATE_CLOSED;
    const HttpResult r = rig.call("POST", "/api/v2/orders", LIMIT_BUY, as(7, KEY_A));
    CHECK_MSG(503 == r.status && str(body(r), "code") == "ADMISSION_CLOSED" && str(body(r), "keyFinal") == "false" &&
            r.headers.count("retry-after"), what(r));
}

// An order the exchange did not take because it checks itself: a code and a text of its own, Retry-After, and the same
// request (same key, same clientOrderId) is taken once afterwards, never answered as a duplicate of the refused one.
TEST(routes_start_check_then_the_same_order_is_taken_once)
{
    Rig rig;
    std::atomic<bool> checking{ true };
    rig.core.hook = [&checking](const session::Command &c) -> std::optional<session::Outcome> {
        if (checking.load())
        {
            return rejectOf(money::CoreRejectReason::START_CHECK, session::templateOf(c));
        }
        return std::nullopt;
    };
    rig.start();
    const std::string order = R"({"marketId":"1","side":"BUY","type":"LIMIT","timeInForce":"GTC","price":"100",)"
        R"("quantity":"0.5","clientOrderId":"0fa1b2c3-d4e5-4f60-8172-93a4b5c6d7e8"})";
    for (int i = 0; i < 2; ++i)
    {
        const HttpResult r = rig.call("POST", "/api/v2/orders", order, as(7, KEY_A));
        const json::object b = body(r);
        CHECK_MSG(503 == r.status && str(b, "code") == "START_CHECK" && str(b, "keyFinal") == "false" &&
                r.headers.count("retry-after") && "1" == r.headers.at("retry-after") && str(b, "retryAfterMs") == "10" &&
                str(b, "error") == "the exchange is checking itself after a restart; new orders and withdrawals wait. "
                    "Nothing was recorded, send the same request again", what(r));
    }
    CHECK(0 == rig.core.applied.load());
    checking = false;
    HttpResult r = rig.call("POST", "/api/v2/orders", order, as(7, KEY_A));
    CHECK_MSG(201 == r.status && str(body(r), "duplicate") == "false", what(r));
    const std::string orderId = str(body(r), "orderId");
    r = rig.call("POST", "/api/v2/orders", order, as(7, KEY_A));
    CHECK_MSG(200 == r.status && str(body(r), "duplicate") == "true" && str(body(r), "orderId") == orderId, what(r));
    CHECK(1 == rig.core.applied.load());
    // every attempt reached the core with the same ids: the gateway kept nothing of the refused ones
    std::lock_guard<std::mutex> l(rig.core.mutex);
    CHECK(4 == rig.core.seen.size());
    for (const session::Command &c : rig.core.seen)
    {
        const auto &create = std::get<wire::CreateOrder>(c);
        CHECK(0x0fa1b2c3d4e54f60LL == create.clientOrderIdHigh && 0x1111111122224333LL == create.requestIdHigh);
    }
}

// Matching is not available: a create and an amend read so in words of their own, nothing is placed, and the same
// create is taken once when matching is back.
TEST(routes_no_matching_then_the_same_order_is_taken_once)
{
    Rig rig;
    std::atomic<int> reason{ money::CoreRejectReason::NO_MATCHING };
    rig.core.hook = [&reason](const session::Command &c) -> std::optional<session::Outcome> {
        if (money::CoreRejectReason::NONE == reason.load())
        {
            return std::nullopt;
        }
        return rejectOf(static_cast<money::CoreRejectReason::Value>(reason.load()), session::templateOf(c));
    };
    rig.start();
    const std::string answer = R"({"error":"the exchange takes no new orders and no amends: matching is not available; )"
        R"(nothing was placed or changed, try again shortly","code":"NO_MATCHING","reason":"NO_MATCHING","detail":null,"keyFinal":false})";
    HttpResult r = rig.call("POST", "/api/v2/orders", LIMIT_BUY, as(7, KEY_A));
    CHECK_MSG(503 == r.status && json::parse(r.body) == json::parse(answer) && r.headers.count("retry-after") &&
            "1" == r.headers.at("retry-after"), what(r));
    CHECK(0 == rig.core.applied.load());
    reason = money::CoreRejectReason::NONE;
    r = rig.call("POST", "/api/v2/orders", LIMIT_BUY, as(7, KEY_A));
    CHECK_MSG(201 == r.status && str(body(r), "duplicate") == "false" && 1 == rig.core.applied.load(), what(r));
}

// Only cancels are open: the core refuses a new order and an amend, a cancel is sent and taken, and the answers say so.
TEST(routes_only_cancels_are_taken)
{
    Rig rig;
    std::atomic<bool> closed{ false };
    rig.core.hook = [&closed](const session::Command &c) -> std::optional<session::Outcome> {
        return closed.load() && !std::holds_alternative<wire::CancelOrder>(c) &&
                (std::holds_alternative<wire::CreateOrder>(c) || std::holds_alternative<wire::AmendOrder>(c))
            ? std::optional<session::Outcome>(rejectOf(money::CoreRejectReason::GATE_CLOSED, session::templateOf(c)))
            : std::nullopt;
    };
    rig.start();
    std::vector<std::string> mine;
    for (const char *key : { "c-1", "c-2" })
    {
        mine.push_back(str(body(rig.call("POST", "/api/v2/orders", LIMIT_BUY, as(7, key))), "orderId"));
    }
    closed = true;
    auto gate = std::make_shared<session::CoreConfig>(*makeConfig(money::GateState::SUSPENDED));
    gate->global.reasons = 1u << money::GateReason::CANCELS_ONLY;
    rig.setConfig(gate);
    HttpResult r = rig.call("POST", "/api/v2/orders", LIMIT_BUY, as(7, KEY_A));
    CHECK_MSG(503 == r.status && str(body(r), "code") == "ADMISSION_CLOSED" && str(body(r), "reason") == "GATE_CLOSED" &&
            str(body(r), "detail").find("only cancels are taken now") == 0, what(r));
    r = rig.call("DELETE", "/api/v2/orders/" + mine[0], "", as(7));
    CHECK_MSG(200 == r.status, "a cancel was not taken while cancels are open: " + what(r));
    r = rig.call("POST", "/api/v2/orders/cancel", R"({"all":true})", as(7));
    CHECK_MSG(200 == r.status && str(body(r), "accepted") == "1", "a bulk cancel was not taken while cancels are open: " + what(r));
    // closed for another reason: no such words
    rig.setConfig(makeConfig(money::GateState::SUSPENDED));
    r = rig.call("POST", "/api/v2/orders", LIMIT_BUY, as(7, KEY_A));
    CHECK_MSG(503 == r.status && r.body.find("only cancels") == std::string::npos, what(r));
}

// A paused exchange takes no cancel either: the answer says nothing was recorded, and the same request is taken once when
// the exchange goes on. A closed one never does. A reason this build does not know is answered in general words.
TEST(routes_paused_closed_and_unknown)
{
    using R = money::CoreRejectReason;
    Rig rig;
    std::atomic<int> reason{ R::EXCHANGE_HELD };
    rig.core.hook = [&reason](const session::Command &c) -> std::optional<session::Outcome> {
        return R::NONE != reason.load() && (std::holds_alternative<wire::CreateOrder>(c) || std::holds_alternative<wire::CancelOrder>(c))
            ? std::optional<session::Outcome>(rejectOf(static_cast<R::Value>(reason.load()), session::templateOf(c)))
            : std::nullopt;
    };
    rig.start();
    struct Row
    {
        int reason;
        const char *code;
        const char *name;
        const char *text;
    };
    for (const Row &row : { Row{ R::EXCHANGE_HELD, "EXCHANGE_PAUSED", "EXCHANGE_PAUSED", "send the same request again when it is open" },
             Row{ R::EXCHANGE_SEALED, "EXCHANGE_CLOSED", "EXCHANGE_CLOSED", "closed for good" },
             Row{ 200, "ADMISSION_CLOSED", "OTHER", "a reason this gateway does not know" } })
    {
        reason = row.reason;
        for (const auto &[method, path, payload] : std::initializer_list<std::tuple<const char *, const char *, std::string>>{
                 { "POST", "/api/v2/orders", LIMIT_BUY }, { "DELETE", "/api/v2/orders/5", "" } })
        {
            const HttpResult r = rig.call(method, path, payload, as(7, KEY_A));
            const json::object b = body(r);
            CHECK_MSG(503 == r.status && str(b, "code") == row.code && str(b, "reason") == row.name &&
                    str(b, "keyFinal") == "false" && str(b, "error").find(row.text) != std::string::npos &&
                    0 == r.headers.count("retry-after"), std::string(method) + ": " + what(r));
            CHECK_MSG(r.body.find("HELD") == std::string::npos && r.body.find("SEALED") == std::string::npos, what(r));
        }
        const HttpResult r = rig.call("POST", "/api/v2/orders/cancel", R"({"orderIds":["5"]})", as(7));
        CHECK_MSG(200 == r.status && r.body.find(std::string(R"("state":"FAILED","code":")") + row.code + R"(","reason":")" +
                row.name + "\"") != std::string::npos, what(r));
    }
    CHECK(0 == rig.core.applied.load());
    reason = R::NONE;
    const HttpResult r = rig.call("POST", "/api/v2/orders", LIMIT_BUY, as(7, KEY_A));
    CHECK_MSG(201 == r.status && str(body(r), "duplicate") == "false" && 1 == rig.core.applied.load(), what(r));
}

// An account whose new orders are blocked: 403 with a text that says cancels still work, and the same key is taken once
// the block is lifted.
TEST(routes_locked_account)
{
    using R = money::CoreRejectReason;
    Rig rig;
    std::atomic<bool> locked{ true };
    rig.core.hook = [&locked](const session::Command &c) -> std::optional<session::Outcome> {
        return locked.load() && std::holds_alternative<wire::CreateOrder>(c)
            ? std::optional<session::Outcome>(rejectOf(R::ACCOUNT_LOCKED, session::templateOf(c))) : std::nullopt;
    };
    rig.start();
    HttpResult r = rig.call("POST", "/api/v2/orders", LIMIT_BUY, as(7, KEY_A));
    CHECK_MSG(403 == r.status && str(body(r), "code") == "ACCOUNT_LOCKED" && str(body(r), "reason") == "ACCOUNT_LOCKED" &&
            str(body(r), "keyFinal") == "false" && 0 == r.headers.count("retry-after") &&
            str(body(r), "error").find("open orders can still be cancelled") != std::string::npos, what(r));
    CHECK(0 == rig.core.applied.load());
    locked = false;
    r = rig.call("POST", "/api/v2/orders", LIMIT_BUY, as(7, KEY_A));
    CHECK_MSG(201 == r.status && str(body(r), "duplicate") == "false" && 1 == rig.core.applied.load(), what(r));
}

// A full exchange: Retry-After and the text say whether waiting helps, and a cancel is taken all the same, with a key
// (sent once more without it) and without one.
TEST(routes_full_exchange)
{
    using R = money::CoreRejectReason;
    Rig rig;
    std::atomic<int> reason{ R::NONE };
    rig.core.hook = [&reason](const session::Command &c) -> std::optional<session::Outcome> {
        const auto *cancel = std::get_if<wire::CancelOrder>(&c);
        const bool refused = std::holds_alternative<wire::CreateOrder>(c) ||
            (nullptr != cancel && R::TOO_MANY_PENDING_REQUESTS == reason.load() &&
                (0 != cancel->requestIdHigh || 0 != cancel->requestIdLow));
        return R::NONE != reason.load() && refused
            ? std::optional<session::Outcome>(rejectOf(static_cast<R::Value>(reason.load()), session::templateOf(c)))
            : std::nullopt;
    };
    rig.start();
    const std::string first = str(body(rig.call("POST", "/api/v2/orders", LIMIT_BUY, as(7, "full-order-1"))), "orderId");
    const std::string second = str(body(rig.call("POST", "/api/v2/orders", LIMIT_BUY, as(7, "full-order-2"))), "orderId");
    for (const auto &[why, waits, text] : std::initializer_list<std::tuple<int, bool, const char *>>{
             { R::TOO_MANY_PENDING_REQUESTS, true, "room comes back by itself" },
             { R::TOO_MANY_OPEN_ORDERS, false, "waiting alone makes no room" } })
    {
        reason = why;
        const HttpResult r = rig.call("POST", "/api/v2/orders", LIMIT_BUY, as(7, KEY_A));
        CHECK_MSG(503 == r.status && str(body(r), "code") == "EXCHANGE_FULL" && str(body(r), "keyFinal") == "false" &&
                str(body(r), "error").find(text) != std::string::npos && waits == (r.headers.count("retry-after") > 0), what(r));
    }
    reason = R::TOO_MANY_PENDING_REQUESTS;
    const std::size_t before = rig.core.count(wire::tid::CANCEL_ORDER);
    HttpResult r = rig.call("DELETE", "/api/v2/orders/" + first, "", as(7, "full-cancel-1"));
    CHECK_MSG(200 == r.status && str(body(r), "orderId") == first, "a cancel met a full exchange: " + what(r));
    CHECK(2 == rig.core.count(wire::tid::CANCEL_ORDER) - before);
    r = rig.call("DELETE", "/api/v2/orders/" + second, "", as(7));
    CHECK_MSG(200 == r.status, "a cancel met a full exchange: " + what(r));
    CHECK(3 == rig.core.count(wire::tid::CANCEL_ORDER) - before);
    reason = R::NONE;
    r = rig.call("POST", "/api/v2/orders", LIMIT_BUY, as(7, KEY_A));
    CHECK_MSG(201 == r.status && str(body(r), "duplicate") == "false", "room again, the same key: " + what(r));
}

// A deposit refused with START_CHECK leaves its key usable: the same request with the same key is booked, exactly once.
TEST(routes_deposit_start_check_then_the_same_key)
{
    using M = money::RejectReason;
    Rig rig;
    rig.treasury = true;
    std::atomic<int> reason{ M::START_CHECK };
    rig.core.hook = [&reason](const session::Command &c) -> std::optional<session::Outcome> {
        if (!std::holds_alternative<session::Deposit>(c) || M::NONE == reason.load())
        {
            return std::nullopt;
        }
        return depositRefused(static_cast<M::Value>(reason.load()));
    };
    rig.start();
    const std::string deposit = R"({"assetId":"2","amount":"5"})";
    HttpResult r = rig.call("POST", "/api/v2/balances/deposit", deposit, as(7, KEY_A));
    CHECK_MSG(503 == r.status && str(body(r), "code") == "START_CHECK" && str(body(r), "keyFinal") == "false" &&
            r.body.find("retryAfterMs") != std::string::npos && r.headers.count("retry-after"), what(r));
    reason = M::CORE_BEHIND;
    r = rig.call("POST", "/api/v2/balances/deposit", deposit, as(7, KEY_A));
    CHECK_MSG(503 == r.status && str(body(r), "code") == "CORE_BEHIND" && str(body(r), "keyFinal") == "false" &&
            r.body.find("retryAfterMs") == std::string::npos && 0 == r.headers.count("retry-after"), what(r));
    CHECK(0 == rig.core.applied.load());
    reason = M::NONE;
    r = rig.call("POST", "/api/v2/balances/deposit", deposit, as(7, KEY_A));
    CHECK_MSG(200 == r.status && str(body(r), "available") == "5" && str(body(r), "duplicate") == "false", what(r));
    r = rig.call("POST", "/api/v2/balances/deposit", deposit, as(7, KEY_A));
    CHECK_MSG(200 == r.status && str(body(r), "available") == "5" && str(body(r), "duplicate") == "true", what(r));
    CHECK_MSG(1 == rig.core.applied.load(), std::to_string(rig.core.applied.load()));
}

// The withdraw reasons through the route, and the same withdrawal taken once afterwards.
TEST(routes_withdraw_start_check_and_core_behind)
{
    using M = money::RejectReason;
    Rig rig;
    rig.treasury = true;
    std::atomic<int> reason{ M::START_CHECK };
    rig.core.hook = [&reason](const session::Command &c) -> std::optional<session::Outcome> {
        if (!std::holds_alternative<session::Withdraw>(c) || M::NONE == reason.load())
        {
            return std::nullopt;
        }
        wire::WithdrawReject w;
        w.reason = static_cast<M::Value>(reason.load());
        session::Outcome o;
        o.templateId = wire::tid::WITHDRAW;
        o.reply = w;
        return o;
    };
    rig.start();
    HttpResult r = rig.call("POST", "/api/v2/balances/deposit", R"({"assetId":"2","amount":"5"})", as(7, KEY_A));
    CHECK_MSG(200 == r.status, what(r));
    const std::string withdraw = R"({"assetId":"2","amount":"2"})";
    r = rig.call("POST", "/api/v2/balances/withdraw", withdraw, as(7, "w1"));
    CHECK_MSG(503 == r.status && str(body(r), "code") == "START_CHECK" && str(body(r), "keyFinal") == "false" &&
            r.headers.count("retry-after"), what(r));
    reason = M::CORE_BEHIND;
    r = rig.call("POST", "/api/v2/balances/withdraw", withdraw, as(7, "w1"));
    CHECK_MSG(503 == r.status && str(body(r), "code") == "CORE_BEHIND" && str(body(r), "keyFinal") == "false" &&
            r.body.find("retryAfterMs") == std::string::npos &&
            0 == r.headers.count("retry-after"), what(r));
    for (const auto &[why, code] : std::initializer_list<std::pair<int, const char *>>{
             { M::EXCHANGE_HELD, "EXCHANGE_PAUSED" }, { M::EXCHANGE_SEALED, "EXCHANGE_CLOSED" }, { M::TOO_MANY_USERS, "EXCHANGE_FULL" },
             { M::LIMITS_MISSING, "ADMISSION_CLOSED" }, { 200, "ADMISSION_CLOSED" } })
    {
        reason = why;
        r = rig.call("POST", "/api/v2/balances/withdraw", withdraw, as(7, "w1"));
        CHECK_MSG(503 == r.status && str(body(r), "code") == code && str(body(r), "keyFinal") == "false" &&
                0 == r.headers.count("retry-after"), what(r));
    }
    reason = M::ACCOUNT_LOCKED;
    r = rig.call("POST", "/api/v2/balances/withdraw", withdraw, as(7, "w1"));
    CHECK_MSG(403 == r.status && str(body(r), "code") == "ACCOUNT_LOCKED" && str(body(r), "keyFinal") == "false" &&
            str(body(r), "error").find("withdrawals are blocked for this account") == 0, what(r));
    reason = M::NONE;
    r = rig.call("POST", "/api/v2/balances/withdraw", withdraw, as(7, "w1"));
    CHECK_MSG(200 == r.status && str(body(r), "available") == "3" && str(body(r), "duplicate") == "false", what(r));
}

TEST(routes_outcomes_504_503_overloaded)
{
    Rig rig;
    std::atomic<int> mode{ 0 };
    rig.core.hook = [&mode](const session::Command &) -> std::optional<session::Outcome> {
        switch (mode.load())
        {
            case 1: return kindOf(session::OutcomeKind::OUTCOME_UNKNOWN);
            case 2: return kindOf(session::OutcomeKind::CORE_UNAVAILABLE, 0);
            case 3: return kindOf(session::OutcomeKind::OVERLOADED, 0); // the query budget at the deadline
            case 4: return kindOf(session::OutcomeKind::INTERNAL);
            default: return std::nullopt;
        }
    };
    rig.start();
    mode = 1;
    HttpResult r = rig.call("POST", "/api/v2/orders", LIMIT_BUY, as(7, KEY_A));
    CHECK_MSG(504 == r.status && str(body(r), "code") == "OUTCOME_UNKNOWN" &&
            r.body.find("same Idempotency-Key") != std::string::npos &&
            r.body.find("(idempotencyWindowMs 60000,") != std::string::npos, what(r));
    // the late reply: the core applied it after all, the retry with the same key gets the stored order
    mode = 0;
    r = rig.call("POST", "/api/v2/orders", LIMIT_BUY, as(7, KEY_A));
    CHECK_MSG(201 == r.status, what(r)); // (the fake applied nothing under the 504; the real core's row is in T1)
    r = rig.call("POST", "/api/v2/orders", LIMIT_BUY, as(7, KEY_A));
    CHECK_MSG(200 == r.status && str(body(r), "duplicate") == "true", what(r));
    mode = 1;
    r = rig.call("GET", "/api/v2/balances", "", as(7));
    CHECK_MSG(504 == r.status && r.body.find("nothing was changed") != std::string::npos, what(r));
    mode = 2;
    r = rig.call("POST", "/api/v2/orders", LIMIT_BUY, as(7, KEY_A));
    CHECK_MSG(503 == r.status && str(body(r), "code") == "CORE_UNAVAILABLE" && r.headers.count("retry-after"), what(r));
    mode = 3;
    r = rig.call("GET", "/api/v2/orders", "", as(9));
    CHECK_MSG(503 == r.status && str(body(r), "code") == "OVERLOADED" && r.headers.count("retry-after"), what(r));
    mode = 4;
    r = rig.call("DELETE", "/api/v2/orders/5", "", as(7));
    CHECK_MSG(500 == r.status && str(body(r), "code") == "INTERNAL", what(r));
    mode = 0;
    rig.ringFull = true; // the command ring is full: nothing queued
    r = rig.call("POST", "/api/v2/orders", LIMIT_BUY, as(7, "another-key"));
    CHECK_MSG(503 == r.status && str(body(r), "code") == "OVERLOADED" && r.headers.count("retry-after"), what(r));
}

TEST(routes_cancel_reoffer_rule)
{
    Rig rig;
    std::atomic<int> mode{ 0 };
    rig.core.hook = [&mode](const session::Command &c) -> std::optional<session::Outcome> {
        using R = money::CoreRejectReason;
        switch (mode.load())
        {
            case 1: return rejectOf(R::UNKNOWN_ORDER, session::templateOf(c), 2); // offered twice, the order is gone
            case 2: return rejectOf(R::NOT_OPEN, session::templateOf(c), 3);
            case 3: return rejectOf(R::NOT_OWNER, session::templateOf(c), 2);
            case 4: return rejectOf(R::UNKNOWN_ORDER, session::templateOf(c), 1);
            case 5: return rejectOf(R::NOT_OPEN, session::templateOf(c), 1);
            default: return std::nullopt;
        }
    };
    rig.start();
    HttpResult r = rig.call("POST", "/api/v2/orders", LIMIT_BUY, as(7, KEY_A));
    const std::string id = str(body(r), "orderId");
    r = rig.call("DELETE", "/api/v2/orders/" + id, "", as(7));
    CHECK_MSG(200 == r.status && str(body(r), "status") == "PENDING_CANCEL" && str(body(r), "duplicate") == "false" &&
            !body(r).contains("reoffered"), what(r));
    {
        std::lock_guard<std::mutex> l(rig.core.mutex);
        const auto &c = std::get<wire::CancelOrder>(rig.core.seen.back());
        CHECK(0 == c.requestIdHigh && 0 == c.requestIdLow && 7 == c.userId); // the gateway mints no cancel key
    }
    mode = 1;
    r = rig.call("DELETE", "/api/v2/orders/" + id, "", as(7));
    CHECK_MSG(200 == r.status && r.body == R"({"orderId":")" + id + R"(","status":"NOT_OPEN","duplicate":true,"reoffered":true})",
        "successful cancel answered NOT_FOUND: " + what(r));
    mode = 2;
    r = rig.call("DELETE", "/api/v2/orders/" + id, "", as(7));
    CHECK_MSG(200 == r.status && str(body(r), "reoffered") == "true", "successful cancel answered NOT_FOUND: " + what(r));
    mode = 3; // another user's order is answered as an unknown one, after a re-offer too
    r = rig.call("DELETE", "/api/v2/orders/" + id, "", as(7));
    CHECK_MSG(200 == r.status && str(body(r), "status") == "NOT_OPEN", what(r));
    mode = 4; // a single-offer cancel of an unknown id is 404
    r = rig.call("DELETE", "/api/v2/orders/" + id, "", as(7));
    CHECK_MSG(404 == r.status, what(r));
    mode = 5;
    r = rig.call("DELETE", "/api/v2/orders/" + id, "", as(7));
    CHECK_MSG(409 == r.status && str(body(r), "code") == "CONFLICT", what(r));
    mode = 1; // a keyed cancel is not covered by the rule: its key replays the exact answer
    r = rig.call("DELETE", "/api/v2/orders/" + id, "", as(7, "cancel-key-1"));
    CHECK_MSG(404 == r.status, what(r));
    {
        std::lock_guard<std::mutex> l(rig.core.mutex);
        const auto &c = std::get<wire::CancelOrder>(rig.core.seen.back());
        CHECK(0 != c.requestIdHigh || 0 != c.requestIdLow);
    }
    mode = 0;
    r = rig.call("DELETE", "/api/v2/orders/abc", "", as(7));
    CHECK_MSG(400 == r.status, what(r));
    r = rig.call("DELETE", "/api/v2/orders/99999999999999999999", "", as(7));
    CHECK_MSG(400 == r.status, what(r));
    r = rig.call("PATCH", "/api/v2/orders/5", "", as(7));
    CHECK_MSG(405 == r.status && r.headers["allow"] == "GET, PUT, DELETE", what(r));
}

// An unkeyed cancel was applied and its answer lost with the session; the exchange was paused before the cancel was offered
// again. The core refuses the second offer (it remembers nothing of a cancel without a key), so the refusal is no answer to
// the first: OUTCOME_UNKNOWN, never "nothing was changed".
TEST(routes_cancel_refused_after_a_reoffer)
{
    Rig rig;
    std::atomic<std::uint32_t> offers{ 2 };
    std::atomic<bool> closed{ false };
    rig.core.hook = [&](const session::Command &c) -> std::optional<session::Outcome> {
        using R = money::CoreRejectReason;
        return std::holds_alternative<wire::CancelOrder>(c) ? std::optional<session::Outcome>(
            rejectOf(closed ? R::EXCHANGE_SEALED : R::EXCHANGE_HELD, wire::tid::CANCEL_ORDER, offers)) : std::nullopt;
    };
    rig.start();
    HttpResult r = rig.call("DELETE", "/api/v2/orders/5", "", as(7));
    CHECK_MSG(504 == r.status && str(body(r), "code") == "OUTCOME_UNKNOWN" &&
            r.body.find("may have been applied") != std::string::npos, "applied cancel told as refused: " + what(r));
    r = rig.call("POST", "/api/v2/orders/cancel", R"({"orderIds":["5"]})", as(7));
    CHECK_MSG(200 == r.status && r.body.find(R"("state":"OUTCOME_UNKNOWN","code":"OUTCOME_UNKNOWN","reoffered":true)") !=
            std::string::npos, "applied cancel told as refused: " + what(r));
    closed = true;
    r = rig.call("DELETE", "/api/v2/orders/5", "", as(7));
    CHECK_MSG(504 == r.status, "applied cancel told as refused: " + what(r));
    closed = false;
    // with a key the core answers a repeat from its stored decision before it looks at the pause: the refusal is exact
    r = rig.call("DELETE", "/api/v2/orders/5", "", as(7, "cancel-key-1"));
    CHECK_MSG(503 == r.status && str(body(r), "code") == "EXCHANGE_PAUSED", what(r));
    offers = 1; // offered once: the refusal is the answer
    r = rig.call("DELETE", "/api/v2/orders/5", "", as(7));
    CHECK_MSG(503 == r.status && str(body(r), "code") == "EXCHANGE_PAUSED", what(r));
    r = rig.call("POST", "/api/v2/orders/cancel", R"({"orderIds":["5"]})", as(7));
    CHECK_MSG(200 == r.status && r.body.find(R"("state":"FAILED","code":"EXCHANGE_PAUSED")") != std::string::npos, what(r));
}

TEST(routes_amend_and_get)
{
    Rig rig;
    rig.start();
    HttpResult r = rig.call("POST", "/api/v2/orders", LIMIT_BUY, as(7, KEY_A));
    const std::string id = str(body(r), "orderId");
    r = rig.call("PUT", "/api/v2/orders/" + id, R"({"price":"101"})", as(7));
    CHECK_MSG(400 == r.status && str(body(r), "code") == "MISSING_IDEMPOTENCY_KEY", what(r));
    r = rig.call("PUT", "/api/v2/orders/" + id, R"({})", as(7, "amend-1"));
    CHECK_MSG(400 == r.status, what(r));
    r = rig.call("PUT", "/api/v2/orders/" + id, R"({"price":"0"})", as(7, "amend-1"));
    CHECK_MSG(400 == r.status, what(r));
    r = rig.call("PUT", "/api/v2/orders/" + id, R"({"price":"101","quantity":"2"})", as(7, "amend-1"));
    CHECK_MSG(200 == r.status && r.body == R"({"orderId":")" + id + R"(","status":"PENDING_REPLACE","duplicate":false})", what(r));
    {
        std::lock_guard<std::mutex> l(rig.core.mutex);
        const auto &c = std::get<wire::AmendOrder>(rig.core.seen.back());
        CHECK(101 * FP == c.newPrice && 2 * FP == c.newQuantity && 7 == c.userId && std::stoll(id) == c.orderId);
    }
    r = rig.call("GET", "/api/v2/orders/" + id, "", as(7));
    json::object b = body(r);
    CHECK_MSG(200 == r.status && str(b, "orderId") == id && str(b, "price") == "100" && str(b, "quantity") == "0.5" &&
            str(b, "type") == "LIMIT" && str(b, "timeInForce") == "GTC" && str(b, "clientOrderId") == "null" &&
            b.contains("displayQuantity") && b.contains("budget") && !b.at("hold").as_object().contains("remaining"), what(r));
    r = rig.call("GET", "/api/v2/orders/" + id, "", as(8)); // another user's order: never shown
    CHECK_MSG(503 == r.status && str(body(r), "code") == "HISTORY_UNAVAILABLE", what(r));
    r = rig.call("GET", "/api/v2/orders/424242", "", as(7));
    CHECK_MSG(503 == r.status && str(body(r), "code") == "HISTORY_UNAVAILABLE", what(r));
    // no retry loop: an order that is not open is not served until history exists, so it waits as long as history does
    CHECK_MSG(r.headers["retry-after"] == "60", "order read not open: Retry-After " + r.headers["retry-after"]);
}

TEST(routes_open_orders_pages_and_read_cache)
{
    Rig rig;
    rig.g.queryMinIntervalMs = 60'000;
    rig.start();
    for (int i = 0; i < 5; ++i)
    {
        const std::string key = "k-" + std::to_string(i);
        const std::string market = i % 2 == 0 ? "1" : "2";
        const HttpResult r = rig.call("POST", "/api/v2/orders", R"({"marketId":")" + market +
            R"(","side":"BUY","type":"LIMIT","timeInForce":"GTC","price":"100","quantity":"1"})", as(7, key.c_str()));
        CHECK(201 == r.status);
    }
    rig.call("POST", "/api/v2/orders", LIMIT_BUY, as(8, KEY_A)); // another user's order
    const std::size_t before = rig.core.count(wire::tid::REQUEST_ORDER_SNAPSHOT);
    HttpResult r = rig.call("GET", "/api/v2/orders", "", as(7));
    json::object b = body(r);
    CHECK_MSG(200 == r.status && b.at("orders").as_array().size() == 5, what(r)); // three pages of two joined
    CHECK(rig.core.count(wire::tid::REQUEST_ORDER_SNAPSHOT) - before == 3);
    CHECK(b.at("asOf").as_object().contains("logPosition"));
    // the identical read inside the interval: from the cache, no query
    r = rig.call("GET", "/api/v2/orders", "", as(7));
    CHECK_MSG(200 == r.status && body(r).at("orders").as_array().size() == 5, what(r));
    CHECK(rig.core.count(wire::tid::REQUEST_ORDER_SNAPSHOT) - before == 3);
    r = rig.call("GET", "/api/v2/orders?marketId=2", "", as(7));
    CHECK_MSG(200 == r.status && body(r).at("orders").as_array().size() == 2, what(r));
    // a command of the user completed here drops the cache
    r = rig.call("DELETE", "/api/v2/orders/1001", "", as(7));
    CHECK(200 == r.status);
    r = rig.call("GET", "/api/v2/orders", "", as(7));
    CHECK_MSG(200 == r.status && body(r).at("orders").as_array().size() == 4, what(r));
    r = rig.call("GET", "/api/v2/orders?marketId=x", "", as(7));
    CHECK_MSG(400 == r.status, what(r));
    r = rig.call("GET", "/api/v2/orders?status=NEW", "", as(7));
    CHECK_MSG(400 == r.status, what(r));
    r = rig.call("GET", "/api/v2/orders?userId=8", "", as(7));
    CHECK_MSG(400 == r.status && r.body.find("userId") != std::string::npos, what(r));
}

// A snapshot page that carries another user's order (a misattributed core reply) never shows it to the caller.
TEST(routes_open_orders_drop_foreign_rows)
{
    Rig rig;
    rig.core.foreignRowUser = 8; // set before the server threads start
    rig.start();
    CHECK(201 == rig.call("POST", "/api/v2/orders", LIMIT_BUY, as(7, KEY_A)).status);
    const HttpResult r = rig.call("GET", "/api/v2/orders", "", as(7));
    CHECK_MSG(200 == r.status && 1 == body(r).at("orders").as_array().size(), what(r));
    CHECK_MSG(r.body.find("999999") == std::string::npos, what(r));
}

TEST(routes_bulk_cancel)
{
    Rig rig;
    rig.g.bulkCancelMax = 3;
    rig.start();
    std::vector<std::string> mine;
    for (int i = 0; i < 6; ++i)
    {
        const std::string key = "b-" + std::to_string(i);
        mine.push_back(str(body(rig.call("POST", "/api/v2/orders", LIMIT_BUY, as(7, key.c_str()))), "orderId"));
    }
    const std::string foreign = str(body(rig.call("POST", "/api/v2/orders", LIMIT_BUY, as(8, KEY_A))), "orderId");
    CHECK(200 == rig.call("DELETE", "/api/v2/orders/" + mine[1], "", as(7)).status); // own, closed
    const std::size_t cancelsBefore = rig.core.count(wire::tid::CANCEL_ORDER);
    // mixed set: own open, own closed, foreign, unknown
    HttpResult r = rig.call("POST", "/api/v2/orders/cancel",
        R"({"orderIds":[")" + mine[0] + R"(",")" + mine[1] + R"(",")" + foreign + R"(","777777"]})", as(7));
    json::object b = body(r);
    CHECK_MSG(200 == r.status && str(b, "requested") == "4" && str(b, "accepted") == "1" && str(b, "truncated") == "true" &&
            str(b, "remaining") == "1", what(r));
    const json::array res = b.at("results").as_array();
    CHECK_MSG(res.size() == 3 && str(res.at(0).as_object(), "state") == "CANCEL_PENDING" &&
            str(res.at(1).as_object(), "state") == "NOT_OPEN" && str(res.at(2).as_object(), "state") == "NOT_FOUND", what(r));
    CHECK(rig.core.count(wire::tid::CANCEL_ORDER) - cancelsBefore == 3);
    {
        std::lock_guard<std::mutex> l(rig.core.mutex);
        for (const auto &c : rig.core.seen)
        {
            if (const auto *x = std::get_if<wire::CancelOrder>(&c))
            {
                CHECK(0 == x->requestIdHigh && 0 == x->requestIdLow); // no requestId entry consumed
            }
        }
    }
    // all:true above the bound: the first 3 open orders in orderId order, truncated, remaining
    r = rig.call("POST", "/api/v2/orders/cancel", R"({"all":true})", as(7));
    b = body(r);
    CHECK_MSG(200 == r.status && str(b, "requested") == "4" && str(b, "accepted") == "3" && str(b, "truncated") == "true" &&
            str(b, "remaining") == "1", what(r));
    CHECK(str(b.at("results").as_array().at(0).as_object(), "orderId") == mine[2]);
    r = rig.call("POST", "/api/v2/orders/cancel", R"({"all":true})", as(7));
    b = body(r);
    CHECK_MSG(200 == r.status && str(b, "requested") == "1" && str(b, "truncated") == "false" && str(b, "remaining") == "0", what(r));
    r = rig.call("POST", "/api/v2/orders/cancel", R"({"all":true})", as(7));
    CHECK_MSG(200 == r.status && str(body(r), "requested") == "0", what(r));
    for (const std::string &bad : { std::string(R"({"orderIds":["1","1"]})"), std::string(R"({"orderIds":[]})"),
             std::string(R"({"orderIds":[1]})"), std::string(R"({"orderIds":["1"],"all":true})"), std::string(R"({})"),
             std::string(R"({"all":false})"), std::string(R"({"orderIds":["1"],"marketId":"1"})") })
    {
        r = rig.call("POST", "/api/v2/orders/cancel", bad, as(7));
        CHECK_MSG(400 == r.status && str(body(r), "code") == "VALIDATION", bad + " -> " + what(r));
    }
    // a re-offered unkeyed cancel that finds the order gone: NOT_OPEN with reoffered
    rig.core.hook = [](const session::Command &c) -> std::optional<session::Outcome> {
        return std::holds_alternative<wire::CancelOrder>(c)
            ? std::optional<session::Outcome>(rejectOf(money::CoreRejectReason::UNKNOWN_ORDER, wire::tid::CANCEL_ORDER, 2))
            : std::nullopt;
    };
    r = rig.call("POST", "/api/v2/orders/cancel", R"({"orderIds":["5"]})", as(7));
    CHECK_MSG(200 == r.status && r.body.find(R"("state":"NOT_OPEN","reoffered":true)") != std::string::npos, what(r));
}

TEST(routes_balances)
{
    Rig rig;
    rig.g.queryMinIntervalMs = 60'000;
    rig.start();
    {
        std::lock_guard<std::mutex> l(rig.core.mutex);
        rig.core.available[{ 7, 2 }] = 12 * FP + 5;
        rig.core.available[{ 8, 1 }] = FP;
    }
    HttpResult r = rig.call("GET", "/api/v2/balances", "", as(7));
    json::object b = body(r);
    CHECK_MSG(200 == r.status && str(b.at("asOf").as_object(), "logPosition") == "777", what(r));
    const json::array a = b.at("assets").as_array();
    CHECK_MSG(a.size() == 2 && str(a.at(0).as_object(), "asset") == "BTC" && str(a.at(0).as_object(), "available") == "0" &&
            str(a.at(1).as_object(), "asset") == "USD" && str(a.at(1).as_object(), "available") == "12.00000005" &&
            str(a.at(1).as_object(), "locked") == "3" && str(a.at(1).as_object(), "total") == "15.00000005", what(r));
    const std::size_t asked = rig.core.count(wire::tid::REQUEST_USER_BALANCES);
    r = rig.call("GET", "/api/v2/balances", "", as(7));
    CHECK(200 == r.status && rig.core.count(wire::tid::REQUEST_USER_BALANCES) == asked); // the read cache
    {
        std::lock_guard<std::mutex> l(rig.core.mutex);
        const auto &q = std::get<wire::RequestUserBalances>(rig.core.seen.back());
        CHECK(7 == q.userId);
    }
    r = rig.call("GET", "/api/v2/balances", "", { { "Authorization", "Bearer dev:7" }, { "Content-Type", "x" } });
    CHECK(200 == r.status);
    r = rig.call("GET", "/api/v2/balances");
    CHECK_MSG(401 == r.status, what(r));
}

TEST(routes_principal_budget_and_history)
{
    Rig rig;
    rig.g.principalRate = Rate{ 1, 60'000, "1/min" };
    rig.g.principalBurst = 3;
    rig.start();
    for (int i = 0; i < 3; ++i)
    {
        // an order read takes a token every time (it has no read cache): 503, the order is not open
        CHECK(503 == rig.call("GET", "/api/v2/orders/5", "", as(7)).status);
    }
    HttpResult r = rig.call("POST", "/api/v2/orders", LIMIT_BUY, as(7, KEY_A));
    CHECK_MSG(429 == r.status && str(body(r), "code") == "RATE_LIMITED" && r.headers.count("retry-after") &&
            str(body(r), "keyFinal") == "false", what(r));
    r = rig.call("POST", "/api/v2/orders", LIMIT_BUY, as(8, KEY_A)); // another principal has its own budget
    CHECK_MSG(201 == r.status, what(r));
    r = rig.call("GET", "/api/v2/orders/history?limit=10", "", as(7));
    CHECK_MSG(503 == r.status && str(body(r), "code") == "HISTORY_UNAVAILABLE", what(r));
    r = rig.call("GET", "/api/v2/fills", "", as(7));
    CHECK_MSG(503 == r.status && str(body(r), "code") == "HISTORY_UNAVAILABLE", what(r));
    r = rig.call("GET", "/api/v2/fills?offset=3", "", as(7));
    CHECK_MSG(400 == r.status, what(r));
    r = rig.call("GET", "/api/v2/fills");
    CHECK_MSG(401 == r.status, what(r));
}

TEST(routes_funded_demo_separates_new_accounts_manual_transfers_and_bots)
{
    Rig rig;
    rig.treasury = true;
    rig.g.fundedDemo = true;
    rig.g.faucetMaxAmount = { FaucetCap{ 1, "0", "BTC", 1, 5 * FP }, FaucetCap{ 2, "5", "USD", 10000 * FP, 0 } };
    rig.start();
    const std::string signup = R"({"username":"alice","password":"secret-1"})";
    auto r = rig.call("POST", "/api/v2/auth/register", signup);
    CHECK_MSG(201 == r.status && str(body(r), "funded") == "true", what(r));
    const auto id = std::stoll(str(body(r), "userId"));
    const Headers user = { { "Authorization", "Bearer " + str(body(r), "token") }, { "Idempotency-Key", KEY_A } };
    {
        std::lock_guard<std::mutex> lock(rig.core.mutex);
        const auto btc = rig.core.available[{ id, 1 }];
        const auto usd = rig.core.available[{ id, 2 }];
        CHECK(btc == 1 && usd == 10000 * FP);
    }
    CHECK(rig.call("POST", "/api/v2/auth/register", signup).status == 409);
    CHECK(rig.core.count(wire::tid::DEPOSIT) == 2);
    const std::string btc = R"({"assetId":"1","amount":"1"})";
    const std::string usd = R"({"assetId":"2","amount":"6"})";
    const std::string deposit = "/api/v2/balances/deposit";
    const Headers bot = { { "X-API-Key", "sim-test-key-900001" }, { "Idempotency-Key", KEY_A } };
    const Headers other = { { "X-API-Key", "sim-test-key-900641" }, { "Idempotency-Key", KEY_A } };
    CHECK(rig.call("POST", deposit, btc, user).status == 404);
    CHECK(rig.call("POST", deposit, usd, user).status == 422);
    CHECK(rig.call("POST", deposit, btc, as(900001, KEY_A)).status == 404);
    CHECK(rig.call("POST", deposit, btc, other).status == 404);
    CHECK(rig.call("POST", deposit, usd, bot).status == 404);
    CHECK(rig.call("POST", "/api/v2/balances/withdraw", btc, bot).status == 404);
    CHECK(rig.call("POST", deposit, R"({"assetId":"1","amount":"5.00000001"})", bot).status == 422);
    CHECK(rig.core.count(wire::tid::DEPOSIT) == 2);
    CHECK(rig.call("POST", deposit, btc, bot).status == 200);
    CHECK(rig.call("POST", deposit, R"({"assetId":"2","amount":"5"})", user).status == 200);
    CHECK(rig.core.count(wire::tid::DEPOSIT) == 4);
}

// The simulator limit: users 900001 to 900640 and 900999, by API key, deposits only.
TEST(routes_funded_demo_simulator_users)
{
    Rig rig;
    rig.treasury = true;
    rig.g.fundedDemo = true;
    rig.g.faucetMaxAmount = { FaucetCap{ 1, "0", "BTC", 0, 5 * FP } };
    rig.start();
    const std::string deposit = "/api/v2/balances/deposit";
    const std::string withdraw = "/api/v2/balances/withdraw";
    const std::string most = R"({"assetId":"1","amount":"5"})";
    const std::string above = R"({"assetId":"1","amount":"5.00000001"})";
    auto key = [](std::int64_t id) {
        return Headers{ { "X-API-Key", "sim-test-key-" + std::to_string(id) }, { "Idempotency-Key", KEY_A } };
    };
    std::size_t funded = 0;
    for (const std::int64_t id : { 900001, 900050, 900051, 900070, 900071, 900640, 900999 })
    {
        HttpResult r = rig.call("POST", deposit, above, key(id));
        CHECK_MSG(422 == r.status, std::to_string(id) + ": " + what(r));
        r = rig.call("POST", withdraw, most, key(id));
        CHECK_MSG(404 == r.status, std::to_string(id) + ": " + what(r));
        CHECK(funded == rig.core.count(wire::tid::DEPOSIT));
        r = rig.call("POST", deposit, most, key(id));
        CHECK_MSG(200 == r.status, std::to_string(id) + ": " + what(r));
        CHECK(++funded == rig.core.count(wire::tid::DEPOSIT));
        std::lock_guard<std::mutex> lock(rig.core.mutex);
        const auto balance = rig.core.available[{ id, 1 }];
        CHECK_MSG(5 * FP == balance, std::to_string(id) + ": " + std::to_string(balance)); // its own account
    }
    for (const std::int64_t id : { 900000, 900641, 900998, 901000 })
    {
        const HttpResult r = rig.call("POST", deposit, most, key(id));
        CHECK_MSG(404 == r.status && str(body(r), "code") == "FEATURE_DISABLED", std::to_string(id) + ": " + what(r));
    }
    // a bearer token never has it, whatever the user id: a development one and a demo account's (ids the core does not
    // know yet: a registration is refused otherwise)
    for (const std::int64_t id : { 900002, 900069 })
    {
        CHECK(404 == rig.call("POST", deposit, most, as(id, KEY_A)).status);
        rig.store.nextId = id;
        HttpResult r = rig.call("POST", "/api/v2/auth/register",
            R"({"username":"user)" + std::to_string(id) + R"(","password":"secret-1"})");
        CHECK_MSG(201 == r.status && str(body(r), "userId") == std::to_string(id), what(r));
        r = rig.call("POST", deposit, most,
            { { "Authorization", "Bearer " + str(body(r), "token") }, { "Idempotency-Key", KEY_A } });
        CHECK_MSG(404 == r.status && str(body(r), "code") == "FEATURE_DISABLED", what(r));
    }
    CHECK(funded == rig.core.count(wire::tid::DEPOSIT) && 0 == rig.core.count(wire::tid::WITHDRAW));
}

TEST(routes_funded_demo_no_registration_on_catalog_mismatch_or_bot_only)
{
    for (bool mismatch : { false, true })
    {
        Rig rig;
        rig.treasury = true;
        rig.g.fundedDemo = true;
        const std::int64_t grant = mismatch ? FP : 0;
        rig.g.faucetMaxAmount = { FaucetCap{ 1, "0", mismatch ? "ETH" : "BTC", grant, FP },
            FaucetCap{ 2, "0", "USD", grant, FP } };
        rig.start();
        auto r = rig.call("POST", "/api/v2/auth/register", R"({"username":"alice","password":"secret-1"})");
        CHECK_MSG(201 == r.status && str(body(r), "funded") == "false", what(r));
        CHECK(rig.core.count(wire::tid::DEPOSIT) == 0);
    }
}

TEST(routes_treasury_lane_off)
{
    Rig rig;
    rig.start();
    HttpResult r = rig.call("POST", "/api/v2/balances/deposit", R"({"assetId":"2","amount":"5"})", as(7, KEY_A));
    CHECK_MSG(404 == r.status && str(body(r), "code") == "FEATURE_DISABLED", what(r));
    r = rig.call("POST", "/api/v2/balances/withdraw", R"({"assetId":"2","amount":"5"})", as(7, KEY_A));
    CHECK_MSG(404 == r.status && str(body(r), "code") == "FEATURE_DISABLED", what(r));
    r = rig.call("POST", "/api/v2/auth/register", R"({"username":"alice","password":"secret-1"})");
    CHECK_MSG(201 == r.status && str(body(r), "funded") == "false", what(r));
    CHECK(0 == rig.core.count(wire::tid::DEPOSIT));
}

TEST(manual_balances_start_empty_and_match_the_asset_code)
{
    Rig rig;
    rig.treasury = true;
    rig.g.manualDemoTransfers = true;
    rig.g.faucetMaxAmount = { FaucetCap{ 1, "2", "ETH" }, FaucetCap{ 2, "5.5", "USD" } };
    rig.start();
    HttpResult r = rig.call("POST", "/api/v2/auth/register", R"({"username":"alice","password":"secret-1"})");
    CHECK_MSG(201 == r.status && str(body(r), "funded") == "false", what(r));
    CHECK(0 == rig.core.count(wire::tid::DEPOSIT));
    const Headers user = { { "Authorization", "Bearer " + str(body(r), "token") }, { "Idempotency-Key", KEY_A } };
    const Headers bot = { { "X-API-Key", "sim-test-key-900001" }, { "Idempotency-Key", KEY_A } };
    r = rig.call("GET", "/api/v2/balances", "", as(7));
    CHECK_MSG(200 == r.status, what(r));
    const json::array assets = body(r).at("assets").as_array();
    CHECK(assets.size() == 2 && !assets.at(0).as_object().contains("demoTransferMax"));
    CHECK("5.5" == str(assets.at(1).as_object(), "demoTransferMax"));
    for (const std::string path : { "/api/v2/balances/deposit", "/api/v2/balances/withdraw" })
    {
        CHECK(rig.call("POST", path, R"({"assetId":"2","amount":"1"})", bot).status == 404);
        CHECK(rig.call("POST", path, R"({"assetId":"2","amount":"1"})", as(7, KEY_A)).status == 404);
        r = rig.call("POST", path, R"({"assetId":"1","amount":"1"})", as(7, KEY_A));
        CHECK_MSG(404 == r.status && str(body(r), "code") == "FEATURE_DISABLED", what(r));
        r = rig.call("POST", path, R"({"assetId":"2","amount":"5.50000001"})", as(7, KEY_A));
        CHECK_MSG(422 == r.status, what(r));
    }
    CHECK(0 == rig.core.count(wire::tid::DEPOSIT));
    r = rig.call("POST", "/api/v2/balances/deposit", R"({"assetId":"2","amount":"5.5"})", user);
    CHECK_MSG(200 == r.status, what(r));
    CHECK(1 == rig.core.count(wire::tid::DEPOSIT));
}

TEST(routes_treasury_lane_on)
{
    Rig rig;
    rig.treasury = true;
    rig.g.faucetRate = Rate{ 1, 60'000, "1/min" };
    rig.g.faucetBurst = 1;
    rig.start();
    HttpResult r = rig.call("POST", "/api/v2/balances/deposit", R"({"assetId":"2","amount":"5.5"})", as(7, KEY_A));
    CHECK_MSG(200 == r.status && r.body == R"({"assetId":"2","amount":"5.5","available":"5.5","duplicate":false})", what(r));
    {
        std::lock_guard<std::mutex> l(rig.core.mutex);
        const auto &d = std::get<session::Deposit>(rig.core.seen.back());
        CHECK(7 == d.command.userId && 0x1111111122224333LL == d.command.requestIdHigh); // the principal, the client's key
    }
    // the faucet rate (one per minute here) refuses the next request of this principal
    r = rig.call("POST", "/api/v2/balances/deposit", R"({"assetId":"2","amount":"5.5"})", as(7, KEY_A));
    CHECK_MSG(429 == r.status && str(body(r), "code") == "RATE_LIMITED" && r.headers.count("retry-after"), what(r));

    // GATEWAY_FAUCET_BURST 1 with "60/min": the bucket holds one token, not the period's 60
    Rig paced;
    paced.treasury = true;
    paced.g.faucetRate = Rate{ 60, 60'000, "60/min" };
    paced.g.faucetBurst = 1;
    paced.start();
    r = paced.call("POST", "/api/v2/balances/deposit", R"({"assetId":"2","amount":"1"})", as(7, "p1"));
    CHECK_MSG(200 == r.status, what(r));
    r = paced.call("POST", "/api/v2/balances/deposit", R"({"assetId":"2","amount":"1"})", as(7, "p2"));
    CHECK_MSG(429 == r.status && str(body(r), "code") == "RATE_LIMITED", what(r));
    Rig burst; // without it the same rate holds the period's count
    burst.treasury = true;
    burst.g.faucetRate = Rate{ 60, 60'000, "60/min" };
    burst.g.faucetBurst = 60;
    burst.start();
    for (const char *key : { "b0", "b1", "b2" })
    {
        r = burst.call("POST", "/api/v2/balances/deposit", R"({"assetId":"2","amount":"1"})", as(7, key));
        CHECK_MSG(200 == r.status, what(r));
    }

    Rig open;
    open.treasury = true;
    open.start();
    r = open.call("POST", "/api/v2/balances/deposit", R"({"assetId":"2","amount":"5.5"})", as(7, KEY_A));
    CHECK(200 == r.status);
    r = open.call("POST", "/api/v2/balances/deposit", R"({"assetId":"2","amount":"5.5"})", as(7, KEY_A));
    CHECK_MSG(200 == r.status && str(body(r), "duplicate") == "true" && str(body(r), "available") == "5.5", what(r));
    r = open.call("POST", "/api/v2/balances/deposit", R"({"assetId":"2","amount":"10000.00000001"})", as(7, "k2"));
    CHECK_MSG(422 == r.status && str(body(r), "code") == "REJECTED" && r.body.find("10000") != std::string::npos, what(r));
    r = open.call("POST", "/api/v2/balances/deposit", R"({"assetId":"1","amount":"2"})", as(7, "k3"));
    CHECK_MSG(200 == r.status, what(r));
    r = open.call("POST", "/api/v2/balances/deposit", R"({"assetId":"2","amount":"0"})", as(7, "k4"));
    CHECK_MSG(400 == r.status, what(r));
    r = open.call("POST", "/api/v2/balances/deposit", R"({"assetId":"2","amount":"1"})", as(7));
    CHECK_MSG(400 == r.status && str(body(r), "code") == "MISSING_IDEMPOTENCY_KEY", what(r));
    r = open.call("POST", "/api/v2/balances/deposit", R"({"assetId":"2","amount":"1","userId":"8"})", as(7, "k5"));
    CHECK_MSG(400 == r.status && r.body.find("userId") != std::string::npos, what(r));
    r = open.call("POST", "/api/v2/balances/withdraw", R"({"assetId":"2","amount":"6"})", as(7, "w1"));
    CHECK_MSG(422 == r.status && str(body(r), "reason") == "INSUFFICIENT_FUNDS" && str(body(r), "keyFinal") == "false", what(r));
    r = open.call("POST", "/api/v2/balances/withdraw", R"({"assetId":"2","amount":"0.5"})", as(7, "w2"));
    CHECK_MSG(200 == r.status && str(body(r), "available") == "5", what(r));
}

// No silent drop at the edge: an assetId the core's asset list does not hold never reaches the core (its decoder would drop the
// frame unanswered).
TEST(routes_treasury_unknown_asset)
{
    Rig rig;
    rig.treasury = true;
    rig.g.faucetMaxAmount.push_back(FaucetCap{ 9, "1" }); // a cap for an asset the core does not list
    rig.core.hook = [](const session::Command &c) -> std::optional<session::Outcome> {
        if (const auto *d = std::get_if<session::Deposit>(&c); d && 9 == d->command.assetId)
        {
            return kindOf(session::OutcomeKind::OUTCOME_UNKNOWN); // the decode drop: never answered
        }
        return std::nullopt;
    };
    rig.start();
    const HttpResult r = rig.call("POST", "/api/v2/balances/deposit", R"({"assetId":"9","amount":"1"})", as(7, KEY_A));
    CHECK_MSG(0 == rig.core.count(wire::tid::DEPOSIT), "request unanswered: decode drop (" + what(r) + ")");
    CHECK_MSG(400 == r.status && str(body(r), "code") == "VALIDATION" && r.body.find("assetId 9") != std::string::npos, what(r));
}

// Register funding: the derived requestId makes a lost ack credit once; `funded` says every deposit was acked.
TEST(reoffer_window_check_once_per_config_version)
{
    // the window must be above twice the request timeout; the check speaks once per loaded config version
    CHECK(reofferFitsWindow(10'002, 5000) && !reofferFitsWindow(10'000, 5000) && !reofferFitsWindow(0, 5000));
    ReofferWindowCheck check(5000);
    CHECK_MSG(!check.check(session::CoreConfig{}).has_value(), "a config not yet read was checked");
    const session::CoreConfig fits = *makeConfig(); // version 3, windows 60000 and 900000
    CHECK_MSG(!check.check(fits).has_value(), "the windows refused against a 5000 ms timeout");
    session::CoreConfig shortWindow = fits;
    shortWindow.head.configVersion = 4;
    shortWindow.head.orderRequestTtlMs = 10'000;
    const auto line = check.check(shortWindow);
    CHECK_MSG(line && std::string::npos != line->find("GATEWAY_REQUEST_TIMEOUT_MS") &&
            std::string::npos != line->find("version 4"),
        line ? *line : std::string("no line for a 10000 ms window against a 5000 ms timeout"));
    CHECK_MSG(!check.check(shortWindow).has_value(), "the same config version reported twice");
    shortWindow.head.configVersion = 5;
    CHECK_MSG(check.check(shortWindow).has_value(), "a new config version with the short window not reported");
    session::CoreConfig shortMoney = fits;
    shortMoney.head.configVersion = 6;
    shortMoney.head.moneyRequestTtlMs = 10'000;
    const auto money = check.check(shortMoney);
    CHECK_MSG(money && std::string::npos != money->find("moneyIdempotencyWindowMs 10000"),
        money ? *money : std::string("no line for a short window of deposits and withdrawals"));
}

TEST(routes_register_funding)
{
    Rig rig;
    rig.treasury = true;
    std::atomic<int> deposits{ 0 };
    rig.core.hook = [&rig, &deposits](const session::Command &c) -> std::optional<session::Outcome> {
        if (std::holds_alternative<session::Deposit>(c) && 1 == ++deposits)
        {
            rig.core.model(c); // the core applies the first deposit, and its ack is lost
            return kindOf(session::OutcomeKind::OUTCOME_UNKNOWN);
        }
        return std::nullopt;
    };
    rig.start();
    HttpResult r = rig.call("POST", "/api/v2/auth/register", R"({"username":"alice","password":"secret-1"})");
    CHECK_MSG(201 == r.status && str(body(r), "funded") == "false", what(r)); // one of the two is not known
    const std::int64_t user = std::stoll(str(body(r), "userId"));
    {
        std::lock_guard<std::mutex> l(rig.core.mutex);
        const std::int64_t btc = rig.core.available[{ user, 1 }];
        const std::int64_t usd = rig.core.available[{ user, 2 }];
        CHECK_MSG(btc == 2 * FP && usd == 10'000 * FP, "registration funded twice (BTC " + rest::formatMoney(btc) +
            ", USD " + rest::formatMoney(usd) + ")");
        std::int64_t h = 0, l2 = 0;
        rest::fundingRequestId(user, 1, h, l2);
        CHECK(rig.core.moneyKeys.count({ user, h, l2 }) == 1);
    }
    CHECK(2 == rig.core.count(wire::tid::DEPOSIT)); // an unknown outcome is not sent again
    CHECK(eventually([&] {
        std::lock_guard<std::mutex> l(rig.store.mutex);
        return 1 == rig.store.sentFunding[user].size() && rig.store.openFunding.empty();
    }));
    CHECK_MSG(rig.api->metrics("gateway_").find("\ngateway_register_funding_unknown 1\n") != std::string::npos,
        "the deposit whose end is not known is not counted");
    // a funding deposit refused: funded false, the user is still created
    rig.core.hook = [](const session::Command &c) -> std::optional<session::Outcome> {
        if (std::holds_alternative<session::Deposit>(c))
        {
            session::Outcome o;
            o.templateId = wire::tid::DEPOSIT;
            wire::DepositReject d;
            d.reason = money::RejectReason::BALANCE_OVERFLOW;
            o.reply = d;
            return o;
        }
        return std::nullopt;
    };
    r = rig.call("POST", "/api/v2/auth/register", R"({"username":"bob","password":"secret-1"})");
    CHECK_MSG(201 == r.status && str(body(r), "funded") == "false", what(r));
}

// Cancel-all at the default bucket (burst 100) with more open orders than the bucket holds: a full bucket pays for the
// whole request (the read plus at most burst - 1 cancels), so the request that matters most is never refused on a full
// bucket.
TEST(routes_bulk_cancel_all_full_bucket)
{
    Rig rig;
    rig.g.principalRate = Rate{ 1, 60'000, "1/min" }; // no refill inside the test
    rig.g.principalBurst = 100;
    rig.start();
    {
        std::lock_guard<std::mutex> l(rig.core.mutex);
        rig.core.pageSize = 1000;
        wire::CreateOrder c;
        c.marketId = 1;
        c.price = 100 * FP;
        c.quantity = FP;
        for (std::int64_t id = 5001; id <= 5150; ++id)
        {
            rig.core.orders[id] = FakeCore::Order{ 7, true, c };
        }
    }
    HttpResult r = rig.call("POST", "/api/v2/orders/cancel", R"({"all":true})", as(7));
    json::object b = body(r);
    CHECK_MSG(200 == r.status && str(b, "requested") == "150" && str(b, "accepted") == "150" &&
            str(b, "truncated") == "false" && str(b, "remaining") == "0",
        "cancel-all refused on a full bucket: " + what(r));
    CHECK_MSG(150 == rig.core.count(wire::tid::CANCEL_ORDER), "cancels sent " + std::to_string(rig.core.count(wire::tid::CANCEL_ORDER)));
    // the bucket is spent now: the next request waits for the refill (429 with Retry-After), never a partial answer
    r = rig.call("POST", "/api/v2/orders/cancel", R"({"all":true})", as(7));
    CHECK_MSG(429 == r.status && r.headers.count("retry-after"), what(r));
}

// A registration deposit refused for now is made up with the same id, in the background; the answer does not wait.
TEST(routes_register_funding_refused_for_now)
{
    using M = money::RejectReason;
    for (const M::Value why : { M::START_CHECK, M::EXCHANGE_HELD, M::LIMITS_MISSING, M::TOO_MANY_PENDING_REQUESTS,
             M::TOO_MANY_USERS })
    {
        Rig rig;
        rig.treasury = true;
        std::atomic<int> refused{ 0 };
        rig.core.hook = [&refused, why](const session::Command &c) -> std::optional<session::Outcome> {
            if (!std::holds_alternative<session::Deposit>(c) || ++refused > 3) // both assets, and one of them again
            {
                return std::nullopt;
            }
            return depositRefused(why);
        };
        rig.start();
        const auto from = std::chrono::steady_clock::now();
        const HttpResult r = rig.call("POST", "/api/v2/auth/register", R"({"username":"alice","password":"secret-1"})");
        CHECK_MSG(201 == r.status && str(body(r), "funded") == "false", what(r));
        CHECK_MSG(std::chrono::steady_clock::now() - from < std::chrono::milliseconds(900), "the answer waited for the money");
        const std::int64_t user = std::stoll(str(body(r), "userId"));
        CHECK_MSG(eventually([&] { return 2 == rig.core.applied.load(); }), "not made up after reason " + std::to_string(why));
        std::this_thread::sleep_for(std::chrono::milliseconds(2500)); // longer than the next pause
        std::lock_guard<std::mutex> l(rig.core.mutex);
        CHECK(2 == rig.core.applied.load());
        CHECK((rig.core.available[{ user, 1 }] == 2 * FP && rig.core.available[{ user, 2 }] == 10'000 * FP));
        for (const std::int32_t asset : { 1, 2 })
        {
            std::int64_t h = 0, low = 0;
            rest::fundingRequestId(user, asset, h, low);
            CHECK_MSG(1 == rig.core.moneyKeys.count({ user, h, low }), "made up under another id");
        }
    }
}

// What is still open after the tries, or after a restart of the gateway, the next login makes up: once, also when two
// logins come at the same time.
TEST(routes_register_funding_made_up_at_login)
{
    Rig rig;
    rig.treasury = true;
    std::atomic<bool> held{ true };
    rig.core.hook = [&held](const session::Command &c) -> std::optional<session::Outcome> {
        if (std::holds_alternative<session::Deposit>(c) && held)
        {
            return depositRefused(money::RejectReason::EXCHANGE_HELD);
        }
        return std::nullopt;
    };
    rig.start();
    rig.api->stopFunding(); // no tries in the background
    const std::string alice = R"({"username":"alice","password":"secret-1"})";
    HttpResult r = rig.call("POST", "/api/v2/auth/register", alice);
    CHECK_MSG(201 == r.status && str(body(r), "funded") == "false", what(r));
    const std::int64_t user = std::stoll(str(body(r), "userId"));
    const auto noted = [&] {
        std::lock_guard<std::mutex> l(rig.store.mutex);
        const auto at = rig.store.openFunding.find(user);
        return rig.store.openFunding.end() == at ? std::size_t(0) : at->second.size();
    };
    CHECK(eventually([&] { return 2 == noted(); }));
    CHECK(200 == rig.call("POST", "/api/v2/auth/login", alice).status); // still held: it stays open
    CHECK(eventually([&] { return 4 == rig.core.count(wire::tid::DEPOSIT) && 2 == noted(); }));
    held = false;
    std::thread other([&] { rig.call("POST", "/api/v2/auth/login", alice); });
    r = rig.call("POST", "/api/v2/auth/login", alice);
    other.join();
    CHECK_MSG(200 == r.status, what(r));
    CHECK(eventually([&] { return 2 == rig.core.applied.load(); }));
    CHECK(200 == rig.call("POST", "/api/v2/auth/login", alice).status);
    std::this_thread::sleep_for(std::chrono::milliseconds(200));
    CHECK_MSG(6 == rig.core.count(wire::tid::DEPOSIT) && 0 == noted(), std::to_string(rig.core.count(wire::tid::DEPOSIT)));
    std::lock_guard<std::mutex> l(rig.core.mutex);
    CHECK((rig.core.available[{ user, 1 }] == 2 * FP && rig.core.available[{ user, 2 }] == 10'000 * FP));
}

// The open deposits could not be taken from the store: whether the row says "sent" now is not known, so it is counted.
TEST(routes_register_funding_take_fails)
{
    Rig rig;
    rig.treasury = true;
    rig.core.hook = [](const session::Command &c) -> std::optional<session::Outcome> {
        return std::holds_alternative<session::Deposit>(c)
            ? std::optional<session::Outcome>(depositRefused(money::RejectReason::EXCHANGE_HELD)) : std::nullopt;
    };
    rig.start();
    rig.api->stopFunding(); // no tries in the background
    const std::string alice = R"({"username":"alice","password":"secret-1"})";
    const HttpResult r = rig.call("POST", "/api/v2/auth/register", alice);
    CHECK_MSG(201 == r.status, what(r));
    const std::string user = str(body(r), "userId");
    CHECK(eventually([&] {
        std::lock_guard<std::mutex> l(rig.store.mutex);
        return 2 == rig.store.openFunding[std::stoll(user)].size();
    }));
    const auto unknown = [&](const char *n) {
        return std::string::npos != rig.api->metrics("gateway_").find(std::string("\ngateway_register_funding_unknown ") + n + "\n");
    };
    CHECK(unknown("0"));
    rig.store.takeFails = true;
    const std::string log = gwtest::capturedStderr(false, [&] {
        CHECK(200 == rig.call("POST", "/api/v2/auth/login", alice).status);
        CHECK_MSG(eventually([&] { return unknown("1"); }), "deposits that could not be taken are not counted");
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
    });
    CHECK_MSG(std::string::npos != log.find("register funding of user " + user), "no line names the user: " + log);
    CHECK(2 == rig.core.count(wire::tid::DEPOSIT));
}

// An amount for an asset the core does not list is never sent; the log says so once for each registration.
TEST(routes_register_funding_unlisted_asset)
{
    Rig rig;
    rig.treasury = true;
    rig.g.faucetMaxAmount.push_back(FaucetCap{ 9, "1" });
    rig.start();
    std::string user;
    const std::string log = gwtest::capturedStderr(false, [&] {
        const HttpResult r = rig.call("POST", "/api/v2/auth/register", R"({"username":"alice","password":"secret-1"})");
        CHECK_MSG(201 == r.status && str(body(r), "funded") == "false", what(r));
        user = str(body(r), "userId");
    });
    const std::string line = "register funding of user " + user + " asset 9";
    const std::size_t at = log.find(line);
    CHECK_MSG(std::string::npos != at && std::string::npos == log.find(line, at + 1), "one line for asset 9: " + log);
    CHECK(2 == rig.core.count(wire::tid::DEPOSIT));
}

// CORE_BEHIND and an outcome that stays unknown are final: nothing is noted, and a login sends nothing.
TEST(routes_register_funding_final)
{
    for (const bool behind : { true, false })
    {
        Rig rig;
        rig.treasury = true;
        rig.core.hook = [&rig, behind](const session::Command &c) -> std::optional<session::Outcome> {
            if (!std::holds_alternative<session::Deposit>(c))
            {
                return std::nullopt;
            }
            if (behind)
            {
                return depositRefused(money::RejectReason::CORE_BEHIND);
            }
            rig.core.model(c); // booked, and every ack is lost
            return kindOf(session::OutcomeKind::OUTCOME_UNKNOWN);
        };
        rig.start();
        const std::string alice = R"({"username":"alice","password":"secret-1"})";
        const HttpResult r = rig.call("POST", "/api/v2/auth/register", alice);
        CHECK_MSG(201 == r.status && str(body(r), "funded") == "false", what(r));
        const std::size_t sent = rig.core.count(wire::tid::DEPOSIT);
        CHECK_MSG(2 == sent, std::to_string(sent));
        CHECK(200 == rig.call("POST", "/api/v2/auth/login", alice).status);
        std::this_thread::sleep_for(std::chrono::milliseconds(1500));
        CHECK_MSG(sent == rig.core.count(wire::tid::DEPOSIT), "a final outcome was sent again");
        std::lock_guard<std::mutex> l(rig.store.mutex);
        CHECK(rig.store.openFunding.empty());
    }
}

// After a leader change the session offers a request again. The answer can be the first offer's refusal while the core
// books the second one, so it does not say that nothing was booked.
TEST(routes_register_funding_two_offers)
{
    Rig rig;
    rig.treasury = true;
    std::atomic<int> deposits{ 0 };
    rig.core.hook = [&rig, &deposits](const session::Command &c) -> std::optional<session::Outcome> {
        if (!std::holds_alternative<session::Deposit>(c) || ++deposits > 2)
        {
            return std::nullopt;
        }
        rig.core.model(c);
        rig.core.moneyKeys.clear(); // and the core has forgotten the request by the time of the next one
        session::Outcome o = depositRefused(money::RejectReason::START_CHECK);
        o.offers = 2;
        return o;
    };
    rig.start();
    const std::string alice = R"({"username":"alice","password":"secret-1"})";
    const HttpResult r = rig.call("POST", "/api/v2/auth/register", alice);
    CHECK_MSG(201 == r.status && str(body(r), "funded") == "false", what(r));
    const std::int64_t user = std::stoll(str(body(r), "userId"));
    std::this_thread::sleep_for(std::chrono::milliseconds(1500)); // longer than the first pause
    CHECK(200 == rig.call("POST", "/api/v2/auth/login", alice).status);
    std::this_thread::sleep_for(std::chrono::milliseconds(300));
    {
        std::lock_guard<std::mutex> l(rig.core.mutex);
        CHECK_MSG((rig.core.available[{ user, 1 }] == 2 * FP && rig.core.available[{ user, 2 }] == 10'000 * FP),
            "registration funded twice (BTC " + rest::formatMoney(rig.core.available[{ user, 1 }]) + ")");
    }
    CHECK(rig.api->metrics("gateway_").find("\ngateway_register_funding_unknown 2\n") != std::string::npos);
    std::lock_guard<std::mutex> l(rig.store.mutex);
    CHECK(rig.store.openFunding.empty() && 2 == rig.store.sentFunding[user].size());
}

// The gateway stops after a made-up deposit went out and before its answer. The next one finds it noted as sent and
// leaves it alone, also when the core has forgotten the request.
TEST(routes_register_funding_stop_after_send)
{
    Rig before;
    before.treasury = true;
    std::atomic<bool> held{ true };
    std::atomic<bool> sent{ false };
    std::atomic<bool> stopped{ false };
    before.core.hook = [&](const session::Command &c) -> std::optional<session::Outcome> {
        if (!std::holds_alternative<session::Deposit>(c))
        {
            return std::nullopt;
        }
        if (held)
        {
            return depositRefused(money::RejectReason::EXCHANGE_HELD);
        }
        before.core.model(c);
        sent = true;
        for (int i = 0; i < 1000 && !stopped; ++i)
        {
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
        }
        return kindOf(session::OutcomeKind::OUTCOME_UNKNOWN);
    };
    before.start();
    before.api->stopFunding();
    const std::string alice = R"({"username":"alice","password":"secret-1"})";
    const HttpResult r = before.call("POST", "/api/v2/auth/register", alice);
    CHECK_MSG(201 == r.status, what(r));
    const std::int64_t user = std::stoll(str(body(r), "userId"));
    const auto open = [&] {
        std::lock_guard<std::mutex> l(before.store.mutex);
        return before.store.openFunding.count(user) > 0 ? before.store.openFunding[user].size() : std::size_t(0);
    };
    CHECK(eventually([&] { return 2 == open(); }));
    held = false;
    CHECK(200 == before.call("POST", "/api/v2/auth/login", alice).status);
    CHECK(eventually([&] { return sent.load(); }));

    Rig after;
    after.treasury = true;
    {
        std::lock_guard<std::mutex> l(before.store.mutex); // what a stop here leaves behind
        after.store.users = before.store.users;
        after.store.openFunding = before.store.openFunding;
        after.store.sentFunding = before.store.sentFunding;
    }
    stopped = true;
    after.start();
    CHECK(200 == after.call("POST", "/api/v2/auth/login", alice).status);
    std::this_thread::sleep_for(std::chrono::milliseconds(300));
    CHECK_MSG(0 == after.core.count(wire::tid::DEPOSIT), "a deposit that was already sent went out again");
}

// Principal binding: a userId in a body or a query is refused, and a cancel always carries the principal's userId, so
// another user's order answers 404 and stays open.
TEST(routes_cancel_owner_binding)
{
    Rig rig;
    rig.start();
    HttpResult r = rig.call("POST", "/api/v2/orders", LIMIT_BUY, as(7, KEY_A));
    const std::string id = str(body(r), "orderId");
    r = rig.call("DELETE", "/api/v2/orders/" + id, "", as(8));
    CHECK_MSG(404 == r.status && str(body(r), "code") == "NOT_FOUND", what(r));
    r = rig.call("DELETE", "/api/v2/orders/" + id + "?userId=7", "", as(8));
    CHECK_MSG(400 == r.status && str(body(r), "code") == "VALIDATION", what(r));
    r = rig.call("POST", "/api/v2/orders/cancel", R"({"orderIds":[")" + id + R"("],"userId":"7"})", as(8));
    CHECK_MSG(400 == r.status && str(body(r), "code") == "VALIDATION", what(r));
    r = rig.call("POST", "/api/v2/orders/cancel", R"({"all":true,"user_id":"7"})", as(8));
    CHECK_MSG(400 == r.status && str(body(r), "code") == "VALIDATION", what(r));
    {
        std::lock_guard<std::mutex> l(rig.core.mutex);
        CHECK_MSG(rig.core.orders.at(std::stoll(id)).open, "cancel of another user's order accepted");
        for (const auto &c : rig.core.seen)
        {
            if (const auto *x = std::get_if<wire::CancelOrder>(&c))
            {
                CHECK_MSG(8 == x->userId, "cancel of another user's order accepted (cancel sent as user " +
                    std::to_string(x->userId) + ")");
            }
        }
    }
}

// Another user's order and an order that does not exist have one answer, byte for byte, on every route that takes an id.
TEST(routes_unknown_and_not_owned_orders_answer_the_same)
{
    using R = money::CoreRejectReason;
    Rig rig;
    std::atomic<bool> owned{ false };
    std::atomic<int> offers{ 1 };
    rig.core.hook = [&](const session::Command &c) -> std::optional<session::Outcome> {
        if (!std::holds_alternative<wire::CancelOrder>(c) && !std::holds_alternative<wire::AmendOrder>(c))
        {
            return std::nullopt;
        }
        return rejectOf(owned ? R::NOT_OWNER : R::UNKNOWN_ORDER, session::templateOf(c), offers.load());
    };
    rig.start();
    for (const int n : { 1, 2 })
    {
        offers = n;
        for (const char *key : { static_cast<const char *>(nullptr), "one-answer-key" })
        {
            const auto both = [&](const std::string &method, const std::string &path, const std::string &text) {
                owned = false;
                const HttpResult unknown = rig.call(method, path, text, as(7, key));
                owned = true;
                const HttpResult other = rig.call(method, path, text, as(7, key));
                CHECK_MSG(unknown.status == other.status && unknown.body == other.body,
                    method + " " + path + ": " + what(unknown) + " / " + what(other));
                return other;
            };
            const HttpResult cancel = both("DELETE", "/api/v2/orders/5", "");
            CHECK_MSG((1 == n || nullptr != key ? 404 : 200) == cancel.status, what(cancel));
            if (nullptr == key)
            {
                both("POST", "/api/v2/orders/cancel", R"({"orderIds":["5"]})");
            }
            else
            {
                const HttpResult amend = both("PUT", "/api/v2/orders/5", R"({"price":"100"})");
                CHECK_MSG(404 == amend.status, what(amend));
            }
        }
    }
}

// NOT_OWNER to a request that names no order can only mean that this gateway's core credential may not act for the user:
// 403, not an unknown order. Every NOT_OWNER is counted, and logged at most once a minute per kind without user data.
TEST(routes_not_owner_without_an_order_is_a_credential_defect)
{
    using R = money::CoreRejectReason;
    constexpr std::int64_t USER = 918273645;
    Rig rig;
    rig.core.hook = [](const session::Command &c) -> std::optional<session::Outcome> {
        return rejectOf(R::NOT_OWNER, session::templateOf(c));
    };
    rig.start();
    std::FILE *captured = std::tmpfile();
    std::fflush(stderr);
    const int saved = ::dup(2);
    ::dup2(::fileno(captured), 2);
    std::vector<HttpResult> refused;
    std::vector<HttpResult> unknown;
    for (int i = 0; i < 3; ++i)
    {
        refused.push_back(rig.call("POST", "/api/v2/orders", LIMIT_BUY, as(USER, KEY_A)));
        unknown.push_back(rig.call("DELETE", "/api/v2/orders/5", "", as(USER)));
    }
    refused.push_back(rig.call("GET", "/api/v2/orders", "", as(USER)));
    refused.push_back(rig.call("GET", "/api/v2/orders/5", "", as(USER)));
    refused.push_back(rig.call("GET", "/api/v2/balances", "", as(USER)));
    const HttpResult bulk = rig.call("POST", "/api/v2/orders/cancel", R"({"orderIds":["5","6"]})", as(USER));
    std::fflush(stderr);
    ::dup2(saved, 2);
    ::close(saved);
    std::rewind(captured);
    std::string log(65536, '\0');
    log.resize(std::fread(log.data(), 1, log.size(), captured));
    std::fclose(captured);

    for (const HttpResult &r : refused)
    {
        CHECK_MSG(403 == r.status && str(body(r), "code") == "FORBIDDEN" && str(body(r), "reason") == "NOT_OWNER" &&
                str(body(r), "keyFinal") == "false", what(r));
    }
    for (const HttpResult &r : unknown)
    {
        CHECK_MSG(404 == r.status && str(body(r), "reason") == "UNKNOWN_ORDER", what(r));
    }
    CHECK_MSG(200 == bulk.status && bulk.body.find("NOT_FOUND") != std::string::npos, what(bulk));
    const std::string m = rig.api->metrics("gateway_");
    CHECK(m.find("gateway_core_not_owner_total{cause=\"credential\"} 6\n") != std::string::npos);
    CHECK(m.find("gateway_core_not_owner_total{cause=\"order\"} 5\n") != std::string::npos);
    const auto count = [&log](const std::string &text) {
        std::size_t n = 0;
        for (std::size_t at = log.find(text); std::string::npos != at; at = log.find(text, at + 1))
        {
            n++;
        }
        return n;
    };
    CHECK_MSG(2 == count("NOT_OWNER") && 1 == count("CRITICAL") && 0 == count(std::to_string(USER)), log);
}

// keyFinal is about a key: an unkeyed cancel's reject never says keyFinal true (there is no key to replay); a keyed one
// keeps the table's value.
TEST(routes_cancel_keyfinal_unkeyed)
{
    Rig rig;
    rig.core.hook = [](const session::Command &c) -> std::optional<session::Outcome> {
        return std::holds_alternative<wire::CancelOrder>(c)
            ? std::optional<session::Outcome>(rejectOf(money::CoreRejectReason::RATE_LIMIT, wire::tid::CANCEL_ORDER))
            : std::nullopt;
    };
    rig.start();
    HttpResult r = rig.call("DELETE", "/api/v2/orders/5", "", as(7));
    CHECK_MSG(429 == r.status && str(body(r), "keyFinal") == "false", "unkeyed cancel answered keyFinal true: " + what(r));
    r = rig.call("DELETE", "/api/v2/orders/5", "", as(7, "cancel-key-2"));
    CHECK_MSG(429 == r.status && str(body(r), "keyFinal") == "true", what(r));
}

// A deposit or withdraw whose outcome is unknown: the 504 names the window and the faucet rate the retry also takes.
TEST(routes_treasury_504_names_faucet_rate)
{
    Rig rig;
    rig.treasury = true;
    rig.core.hook = [](const session::Command &c) -> std::optional<session::Outcome> {
        return std::holds_alternative<session::Deposit>(c) ? std::optional<session::Outcome>(kindOf(session::OutcomeKind::OUTCOME_UNKNOWN))
                                                             : std::nullopt;
    };
    rig.start();
    const HttpResult r = rig.call("POST", "/api/v2/balances/deposit", R"({"assetId":"2","amount":"1"})", as(7, KEY_A));
    CHECK_MSG(504 == r.status && str(body(r), "code") == "OUTCOME_UNKNOWN" &&
            str(body(r), "detail").find("(moneyIdempotencyWindowMs 900000,") != std::string::npos &&
            str(body(r), "detail").find("GATEWAY_FAUCET_RATE") != std::string::npos, what(r));
}

// ---------------------------------------------------------------- history (the read layer over a stub store)

namespace {

const std::string HISTORY_ORDER = R"({"orderId":"900","clientOrderId":null,"marketId":"1","side":"BUY","type":"LIMIT",)"
    R"("timeInForce":"GTC","price":"100","stopPrice":null,"quantity":"1","filledQuantity":"1","remainingQuantity":"0",)"
    R"("status":"FILLED","reason":null,"meReason":null,"meOrderId":"55","hold":{"assetId":"2","amount":"100",)"
    R"("remaining":"0"},"createdAt":1800000000000,"updatedAt":1800000000500})";

std::string cursorFor(history::Kind kind, const history::Filter &f = {})
{
    return history::encodeCursor(kind, f, history::Key{ 1'800'000'000'000, 900, 901 });
}

bool waitFor(const std::function<bool()> &done, int ms = 5000)
{
    const auto until = std::chrono::steady_clock::now() + std::chrono::milliseconds(ms);
    while (!done() && std::chrono::steady_clock::now() < until)
    {
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    return done();
}

}

TEST(routes_history_validation)
{
    StubHistory stub;
    Rig rig;
    rig.g.historyLimitMax = 50;
    rig.history = &stub;
    rig.start();
    history::Filter market1;
    market1.marketId = 1;
    const std::vector<std::pair<std::string, std::string>> bad = {
        { "/api/v2/orders/history?limit=0", "limit" },
        { "/api/v2/orders/history?limit=51", "limit" },          // above GATEWAY_HISTORY_LIMIT_MAX: 400, never clamped
        { "/api/v2/orders/history?limit=abc", "limit" },
        { "/api/v2/orders/history?limit=-1", "limit" },
        { "/api/v2/orders/history?limit=", "limit" },
        { "/api/v2/orders/history?marketId=0", "marketId" },
        { "/api/v2/orders/history?status=OPEN", "status" },
        { "/api/v2/orders/history?orderId=5", "orderId" },        // fills only
        { "/api/v2/fills?status=FILLED", "status" },              // orders only
        { "/api/v2/fills?orderId=x", "orderId" },
        { "/api/v2/orders/history?offset=10", "offset" },         // the old paging is refused, never ignored
        { "/api/v2/orders/history?userId=8", "userId" },
        { "/api/v2/orders/history?cursor=", "cursor" },
        { "/api/v2/orders/history?cursor=%%%", "escape" },
        { "/api/v2/orders/history?cursor=bm90LWEtY3Vyc29y", "cursor" },                      // "not-a-cursor"
        { "/api/v2/orders/history?cursor=" + cursorFor(history::Kind::FILLS), "another route" },
        { "/api/v2/fills?cursor=" + cursorFor(history::Kind::ORDERS), "another route" },
        { "/api/v2/orders/history?cursor=" + cursorFor(history::Kind::ORDERS, market1), "another filter" },
        { "/api/v2/orders/history?marketId=2&cursor=" + cursorFor(history::Kind::ORDERS, market1), "another filter" },
    };
    for (const auto &[target, why] : bad)
    {
        const HttpResult r = rig.call("GET", target, "", as(7));
        CHECK_MSG(400 == r.status && str(body(r), "code") == "VALIDATION", target + " (" + why + "): " + what(r));
    }
    // a trail cursor of another order: the hint names the order, not query fields the trail does not take
    {
        history::Filter order3;
        order3.orderId = 3;
        const HttpResult r = rig.call("GET", "/api/v2/orders/1/trail?cursor=" + cursorFor(history::Kind::TRAIL, order3),
            "", as(7));
        CHECK_MSG(400 == r.status && str(body(r), "code") == "VALIDATION" &&
            str(body(r), "detail") == "the cursor was issued for another order", what(r));
    }
    CHECK_MSG(0 == stub.calls.load(), "a refused request reached the store");
    // the same cursor with its own filter is accepted
    const HttpResult ok = rig.call("GET", "/api/v2/orders/history?marketId=1&cursor=" +
        cursorFor(history::Kind::ORDERS, market1), "", as(7));
    CHECK_MSG(200 == ok.status, what(ok));
    CHECK(401 == rig.call("GET", "/api/v2/orders/history").status);
}

TEST(routes_history_pages)
{
    StubHistory stub;
    stub.canned.items = { HISTORY_ORDER };
    stub.canned.nextCursor = "next-page";
    stub.canned.ageMs = 1234;
    Rig rig;
    rig.history = &stub;
    rig.start();
    HttpResult r = rig.call("GET", "/api/v2/orders/history", "", as(7));
    json::object b = body(r);
    CHECK_MSG(200 == r.status && str(b, "nextCursor") == "next-page" && b.at("items").as_array().size() == 1 &&
            str(b.at("asOf").as_object(), "ageMs") == "1234" &&
            str(b.at("items").as_array().at(0).as_object(), "status") == "FILLED", what(r));
    r = rig.call("GET", "/api/v2/orders/history?limit=7&marketId=1&status=CANCELLED", "", as(8));
    CHECK_MSG(200 == r.status, what(r));
    stub.canned.nextCursor.reset();
    stub.canned.items.clear();
    r = rig.call("GET", "/api/v2/fills?limit=1000&orderId=900", "", as(9));
    CHECK_MSG(200 == r.status && r.body == R"({"items":[],"nextCursor":null,"asOf":{"ageMs":1234,"stale":false,"eventSeq":0,"completeFrom":null}})",
        what(r));
    std::lock_guard<std::mutex> l(stub.mutex);
    CHECK(stub.requests.size() == 3);
    if (stub.requests.size() == 3)
    {
        const auto &a = stub.requests[0];
        CHECK(history::Kind::ORDERS == a.kind && 7 == a.userId && 100 == a.limit && !a.after && 0 == a.filter.marketId);
        const auto &c = stub.requests[1];
        CHECK(8 == c.userId && 7 == c.limit && 1 == c.filter.marketId && "CANCELLED" == c.filter.status);
        const auto &f = stub.requests[2];
        CHECK(history::Kind::FILLS == f.kind && 9 == f.userId && 1000 == f.limit && 900 == f.filter.orderId);
    }
}

TEST(routes_history_unavailable_and_busy)
{
    {
        Rig rig; // no GATEWAY_PG_URL: no store
        rig.start();
        for (const char *target : { "/api/v2/orders/history", "/api/v2/fills" })
        {
            HttpResult r = rig.call("GET", target, "", as(7));
            CHECK_MSG(503 == r.status && str(body(r), "code") == "HISTORY_UNAVAILABLE" && r.headers["retry-after"] == "60",
                what(r));
        }
        CHECK(rig.api->metrics("gw_").find("history_reads_total{query=\"fills\",result=\"unavailable\",cause=\"unconfigured\"} 1") != std::string::npos);
    }
    StubHistory stub;
    Rig rig;
    rig.g.historyRetryAfterMs = 30'000;
    rig.historyThreads = 1;
    rig.historyQueue = 1;
    rig.history = &stub;
    rig.start();
    // every cause is one public body; the cause is in the metrics
    std::string first;
    for (HistoryCause cause : { HistoryCause::ABSENT, HistoryCause::UNREACHABLE, HistoryCause::TIMEOUT,
             HistoryCause::NO_HEARTBEAT })
    {
        stub.answer = HistoryAnswer{ HistoryStatus::UNAVAILABLE, cause };
        HttpResult r = rig.call("GET", "/api/v2/fills", "", as(7));
        CHECK_MSG(503 == r.status && str(body(r), "code") == "HISTORY_UNAVAILABLE" && r.headers["retry-after"] == "30",
            what(r));
        first = first.empty() ? r.body : first;
        CHECK_MSG(r.body == first, std::string("the body names the cause ") + nameOf(cause) + ": " + r.body);
    }
    const std::string m = rig.api->metrics("gw_");
    for (const char *cause : { "absent", "unreachable", "timeout", "no_heartbeat" })
    {
        CHECK_MSG(m.find("history_reads_total{query=\"fills\",result=\"unavailable\",cause=\"" + std::string(cause) +
            "\"} 1") != std::string::npos, std::string("no metric for ") + cause);
    }
    // one worker, a queue of one: the third concurrent read is 503 HISTORY_BUSY at once
    stub.answer = HistoryAnswer{ HistoryStatus::OK, HistoryCause::NONE };
    stub.hold(true);
    std::vector<std::thread> readers;
    std::vector<HttpResult> results(2);
    for (int i = 0; i < 2; ++i)
    {
        readers.emplace_back([&rig, &results, i] { results[i] = rig.call("GET", "/api/v2/orders/history", "", as(7)); });
        if (0 == i)
        {
            CHECK(waitFor([&stub] { return 1 == stub.waiting.load(); }));
        }
    }
    CHECK(waitFor([&rig] { return 1 == rig.historyPool->queued(); }));
    const HttpResult busy = rig.call("GET", "/api/v2/orders/history", "", as(7));
    CHECK_MSG(503 == busy.status && str(body(busy), "code") == "HISTORY_BUSY" && busy.headers.count("retry-after") &&
            busy.ms < 1000, what(busy));
    // the order path never waits on history
    const HttpResult order = rig.call("POST", "/api/v2/orders", LIMIT_BUY, as(7, KEY_A));
    CHECK_MSG(201 == order.status, what(order));
    stub.hold(false);
    for (std::thread &t : readers)
    {
        t.join();
    }
    CHECK_MSG(200 == results[0].status && 200 == results[1].status, what(results[0]) + " / " + what(results[1]));
    const std::string m2 = rig.api->metrics("gw_");
    CHECK(m2.find("gw_pg_history_refused_total 1") != std::string::npos);
    CHECK(m2.find("history_reads_total{query=\"orders\",result=\"busy\",cause=\"none\"} 1") != std::string::npos);
}

TEST(routes_history_queued_past_its_deadline_is_busy)
{
    StubHistory stub;
    Rig rig;
    rig.g.pgStatementTimeoutMs = 200; // one history read's deadline, queue wait included
    rig.historyThreads = 1;
    rig.historyQueue = 4;
    rig.history = &stub;
    rig.start();
    stub.hold(true);
    HttpResult first;
    HttpResult second;
    std::thread one([&] { first = rig.call("GET", "/api/v2/orders/history", "", as(7)); });
    CHECK(waitFor([&stub] { return 1 == stub.waiting.load(); }));
    std::thread two([&] { second = rig.call("GET", "/api/v2/fills", "", as(7)); });
    CHECK(waitFor([&rig] { return 1 == rig.historyPool->queued(); }));
    std::this_thread::sleep_for(std::chrono::milliseconds(400)); // past the queued read's deadline
    stub.hold(false);
    one.join();
    two.join();
    CHECK_MSG(200 == first.status, what(first)); // it started inside its deadline
    // the client of the queued read has waited out its deadline: 503 HISTORY_BUSY, the store is never asked
    CHECK_MSG(503 == second.status && str(body(second), "code") == "HISTORY_BUSY" && second.headers.count("retry-after"),
        what(second));
    CHECK_MSG(1 == stub.calls.load(), "store calls: " + std::to_string(stub.calls.load()));
    CHECK(rig.api->metrics("gw_").find("history_reads_total{query=\"fills\",result=\"busy\",cause=\"expired\"} 1") !=
        std::string::npos);
}

TEST(routes_order_from_history)
{
    StubHistory stub;
    Rig rig;
    rig.history = &stub;
    rig.start();
    HttpResult r = rig.call("POST", "/api/v2/orders", LIMIT_BUY, as(7, KEY_A));
    const std::string open = str(body(r), "orderId");
    {
        std::lock_guard<std::mutex> l(rig.core.mutex);
        FakeCore::Order closed;
        closed.userId = 7;
        closed.open = false;
        rig.core.orders[900] = closed;
        FakeCore::Order foreign;
        foreign.userId = 8;
        foreign.open = false;
        rig.core.orders[901] = foreign;
    }
    stub.orders[{ 7, 900 }] = HISTORY_ORDER;
    stub.orders[{ 8, 901 }] = HISTORY_ORDER;
    // open: the core answers, history is not asked
    r = rig.call("GET", "/api/v2/orders/" + open, "", as(7));
    CHECK_MSG(200 == r.status && str(body(r), "orderId") == open && 0 == stub.calls.load(), what(r));
    // not open: the caller's row in history, with the read's asOf (stale above GATEWAY_HISTORY_STALE_MS, 5000)
    stub.canned.ageMs = 7000;
    stub.canned.eventSeq = 41;
    stub.canned.completeFromUs = 1'800'000'000'000'123; // the history began later: every answer says from when
    r = rig.call("GET", "/api/v2/orders/900", "", as(7));
    CHECK_MSG(200 == r.status && r.body == HISTORY_ORDER.substr(0, HISTORY_ORDER.size() - 1) +
        R"(,"asOf":{"ageMs":7000,"stale":true,"eventSeq":41,"completeFrom":1800000000000123}})", what(r));
    // another user's closed order, another user's open order, an unknown id: one 404 body for all three
    const HttpResult foreign = rig.call("GET", "/api/v2/orders/901", "", as(7));
    const HttpResult foreignOpen = rig.call("GET", "/api/v2/orders/" + open, "", as(8));
    const HttpResult unknown = rig.call("GET", "/api/v2/orders/424242", "", as(7));
    CHECK_MSG(404 == unknown.status && str(body(unknown), "code") == "NOT_FOUND", what(unknown));
    CHECK_MSG(foreign.status == unknown.status && foreign.body == unknown.body, what(foreign) + " vs " + what(unknown));
    CHECK_MSG(foreignOpen.status == unknown.status && foreignOpen.body == unknown.body, what(foreignOpen));
    // history down: today's 503 HISTORY_UNAVAILABLE with the history Retry-After
    stub.answer = HistoryAnswer{ HistoryStatus::UNAVAILABLE, HistoryCause::UNREACHABLE };
    r = rig.call("GET", "/api/v2/orders/900", "", as(7));
    CHECK_MSG(503 == r.status && str(body(r), "code") == "HISTORY_UNAVAILABLE" && r.headers["retry-after"] == "60",
        what(r));
    const std::string downBody = r.body;
    // not projected yet (above applied_order_id): the same body, the short Retry-After, never 404
    stub.answer = HistoryAnswer{ HistoryStatus::UNAVAILABLE, HistoryCause::LAGGING };
    r = rig.call("GET", "/api/v2/orders/902", "", as(7));
    CHECK_MSG(503 == r.status && r.body == downBody && r.headers["retry-after"] == "1", what(r));
    CHECK(rig.api->metrics("gw_").find("history_reads_total{query=\"order\",result=\"unavailable\",cause=\"lagging\"} 1") !=
        std::string::npos);
    // every store call carried one deadline, GATEWAY_PG_STATEMENT_TIMEOUT_MS (2000) from when it was queued
    {
        std::lock_guard<std::mutex> l(stub.mutex);
        const std::int64_t now = std::chrono::duration_cast<std::chrono::nanoseconds>(
            std::chrono::steady_clock::now().time_since_epoch()).count();
        for (const std::int64_t d : stub.deadlines)
        {
            CHECK_MSG(d > now - 2'000'000'000LL && d <= now + 2'000'000'000LL, "deadline " + std::to_string(d - now));
        }
        CHECK(!stub.deadlines.empty());
    }
}

TEST(routes_history_never_blocks_the_core_completion)
{
    StubHistory stub;
    Rig rig;
    rig.history = &stub;
    rig.start();
    {
        std::lock_guard<std::mutex> l(rig.core.mutex);
        FakeCore::Order closed;
        closed.userId = 7;
        closed.open = false;
        rig.core.orders[900] = closed;
    }
    stub.orders[{ 7, 900 }] = HISTORY_ORDER;
    stub.hold(true);
    HttpResult held;
    std::thread reader([&] { held = rig.call("GET", "/api/v2/orders/900", "", as(7)); });
    CHECK(waitFor([&stub] { return 1 == stub.waiting.load(); }));
    // the core's completion thread (one thread in this rig) handed the lookup over and is free: an order still goes
    const HttpResult order = rig.call("POST", "/api/v2/orders", LIMIT_BUY, as(7, KEY_A));
    CHECK_MSG(201 == order.status && order.ms < 1000, "core completion blocked by a history read: " + what(order));
    stub.hold(false);
    reader.join();
    CHECK_MSG(200 == held.status, what(held));
}

// GET /balances/movements: read from the money store only (a history store never stands in for it), the caller's
// own rows (the user comes from the credential, never the request), the asset filter and cursor checked before any
// read, the asset codes of the core config handed to the renderer.
TEST(routes_balance_movements)
{
    {
        // no money database: 503 MOVEMENTS_UNAVAILABLE, even with a history store at hand
        StubHistory hist;
        Rig rig;
        rig.history = &hist;
        rig.start();
        HttpResult r = rig.call("GET", "/api/v2/balances/movements", "", as(7));
        CHECK_MSG(503 == r.status && str(body(r), "code") == "MOVEMENTS_UNAVAILABLE" && !r.headers["retry-after"].empty(),
            what(r));
        CHECK_MSG(0 == hist.calls.load(), "the history store answered a movements read");
    }
    StubHistory money;
    Rig rig;
    rig.g.historyLimitMax = 50;
    rig.money = &money;
    rig.start();
    history::Filter usd;
    usd.assetId = 0;
    const std::vector<std::pair<std::string, std::string>> bad = {
        { "/api/v2/balances/movements?limit=0", "limit" },
        { "/api/v2/balances/movements?limit=51", "limit" },
        { "/api/v2/balances/movements?assetId=-1", "assetId" },
        { "/api/v2/balances/movements?assetId=01", "assetId" },
        { "/api/v2/balances/movements?assetId=x", "assetId" },
        { "/api/v2/balances/movements?userId=8", "userId" },
        { "/api/v2/balances/movements?marketId=1", "marketId" },
        { "/api/v2/balances/movements?cursor=" + cursorFor(history::Kind::FILLS), "another route" },
        { "/api/v2/balances/movements?assetId=1&cursor=" + cursorFor(history::Kind::MOVEMENTS, usd), "another filter" },
    };
    for (const auto &[target, why] : bad)
    {
        const HttpResult r = rig.call("GET", target, "", as(7));
        CHECK_MSG(400 == r.status && str(body(r), "code") == "VALIDATION", target + " (" + why + "): " + what(r));
    }
    CHECK_MSG(0 == money.calls.load(), "a refused request reached the store");
    CHECK(401 == rig.call("GET", "/api/v2/balances/movements").status);
    CHECK(405 == rig.call("POST", "/api/v2/balances/movements", "{}", as(7)).status);

    money.canned.items = { R"({"journalSeq":4,"legNo":1})", R"({"journalSeq":2,"legNo":0})" };
    money.canned.nextCursor = "NEXT";
    const HttpResult r = rig.call("GET", "/api/v2/balances/movements?assetId=0&limit=2&cursor=" +
        cursorFor(history::Kind::MOVEMENTS, usd), "", as(7));
    CHECK_MSG(200 == r.status, what(r));
    const json::object b = body(r);
    CHECK_MSG(b.at("items").as_array().size() == 2 && str(b, "nextCursor") == "NEXT" && !b.contains("asOf"), what(r));
    CHECK(1 == money.requests.size());
    if (1 == money.requests.size())
    {
        const history::PageRequest &q = money.requests[0];
        CHECK(history::Kind::MOVEMENTS == q.kind && 7 == q.userId && 0 == q.filter.assetId && 2 == q.limit && q.after);
        CHECK_MSG(!q.assetCodes.empty(), "the asset codes of the core config were not handed to the renderer");
    }
    // the database cannot answer: one 503 MOVEMENTS_UNAVAILABLE
    money.answer = HistoryAnswer{ HistoryStatus::UNAVAILABLE, HistoryCause::UNREACHABLE };
    const HttpResult down = rig.call("GET", "/api/v2/balances/movements", "", as(7));
    CHECK_MSG(503 == down.status && str(body(down), "code") == "MOVEMENTS_UNAVAILABLE", what(down));
}

namespace {

std::int64_t steadyNowNs()
{
    return std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now().time_since_epoch())
        .count();
}

// The value of one series line `series` (name and labels exactly as rendered) in a /metrics text; -1 when absent.
double metricValue(const std::string &text, const std::string &series)
{
    const std::string head = series + " ";
    std::size_t at = 0;
    while ((at = text.find(head, at)) != std::string::npos)
    {
        if (0 == at || '\n' == text[at - 1])
        {
            return std::stod(text.substr(at + head.size(), text.find('\n', at) - at - head.size()));
        }
        at += head.size();
    }
    return -1;
}

}

// Order latency metrics through the routes: the core answers after 30 ms (the hook stamps submittedNs and completedNs
// on the steady clock as the session does), so the core stage and the total land above le="0.03"; _count is the number
// of answered core requests; a request refused before the core is outcome="local" and never in a stage; no anomaly.
TEST(routes_order_latency_metrics)
{
    Rig rig;
    std::atomic<int> mode{ 0 };
    rig.core.hook = [&rig, &mode](const session::Command &c) -> std::optional<session::Outcome> {
        session::Outcome o = 1 == mode.load() ? kindOf(session::OutcomeKind::OUTCOME_UNKNOWN) : rig.core.model(c);
        o.submittedNs = steadyNowNs();
        std::this_thread::sleep_for(std::chrono::milliseconds(30));
        o.completedNs = steadyNowNs();
        return o;
    };
    rig.start();
    std::string orderId;
    for (int i = 0; i < 3; ++i)
    {
        const HttpResult r = rig.call("POST", "/api/v2/orders", LIMIT_BUY, as(7, ("lat-" + std::to_string(i)).c_str()));
        CHECK_MSG(201 == r.status, what(r));
        orderId = str(body(r), "orderId");
    }
    HttpResult r = rig.call("PUT", "/api/v2/orders/" + orderId, R"({"price":"101"})", as(7, "lat-amend"));
    CHECK_MSG(200 == r.status, what(r));
    r = rig.call("DELETE", "/api/v2/orders/" + orderId, "", as(7));
    CHECK_MSG(200 == r.status, what(r));
    mode = 1; // a 504: in the total (outcome core), never in a stage
    r = rig.call("POST", "/api/v2/orders", LIMIT_BUY, as(7, "lat-504"));
    CHECK_MSG(504 == r.status, what(r));
    mode = 0;
    // refused before the core: no key, no credential, a cancel with a body, a bad path id
    const std::size_t seenBefore = rig.core.count(wire::tid::CREATE_ORDER) + rig.core.count(wire::tid::CANCEL_ORDER);
    CHECK(400 == rig.call("POST", "/api/v2/orders", LIMIT_BUY, as(7)).status);
    CHECK(401 == rig.call("POST", "/api/v2/orders", LIMIT_BUY, Headers{ { "Idempotency-Key", "lat-anon" } }).status);
    CHECK(400 == rig.call("DELETE", "/api/v2/orders/" + orderId, "{}", as(7)).status);
    CHECK(400 == rig.call("DELETE", "/api/v2/orders/abc", "", as(7)).status);
    CHECK(seenBefore == rig.core.count(wire::tid::CREATE_ORDER) + rig.core.count(wire::tid::CANCEL_ORDER));

    const std::string m = rig.api->metrics("gateway_");
    auto v = [&m](const std::string &series) { return metricValue(m, series); };
    const std::string total = "gateway_order_latency_seconds";
    const std::string stage = "gateway_order_stage_seconds";
    CHECK_MSG(m.find("# TYPE gateway_order_latency_seconds histogram\n") != std::string::npos, m);
    CHECK_MSG(m.find("# TYPE gateway_order_stage_seconds histogram\n") != std::string::npos, m);
    CHECK_MSG(m.find("# TYPE gateway_order_latency_window_max_seconds gauge\n") != std::string::npos, m);
    CHECK_MSG(m.find("# TYPE gateway_order_stage_window_max_seconds gauge\n") != std::string::npos, m);
    CHECK_MSG(m.find("# TYPE gateway_order_latency_anomalies_total counter\n") != std::string::npos, m);
    // _count: every answered core request, by route
    CHECK_MSG(4 == v(total + "_count{route=\"create\",outcome=\"core\"}"), m);
    CHECK_MSG(1 == v(total + "_count{route=\"amend\",outcome=\"core\"}"), m);
    CHECK_MSG(1 == v(total + "_count{route=\"cancel\",outcome=\"core\"}"), m);
    // the refusals: only in outcome local
    CHECK_MSG(2 == v(total + "_count{route=\"create\",outcome=\"local\"}"), m);
    CHECK_MSG(2 == v(total + "_count{route=\"cancel\",outcome=\"local\"}"), m);
    CHECK_MSG(0 == v(total + "_count{route=\"amend\",outcome=\"local\"}"), m);
    // stages: the replies only (the 504 has none)
    for (const char *s : { "queue", "core", "local" })
    {
        CHECK_MSG(3 == v(stage + "_count{route=\"create\",stage=\"" + s + "\"}"), std::string(s) + "\n" + m);
        CHECK_MSG(1 == v(stage + "_count{route=\"cancel\",stage=\"" + s + "\"}"), std::string(s) + "\n" + m);
        CHECK_MSG(1 == v(stage + "_count{route=\"amend\",stage=\"" + s + "\"}"), std::string(s) + "\n" + m);
    }
    // the 30 ms core reply: above 30 ms (nothing at or below le 0.03), within 100 ms (a loaded machine's margin)
    CHECK_MSG(0 == v(stage + "_bucket{route=\"create\",stage=\"core\",le=\"0.03\"}"), m);
    CHECK_MSG(3 == v(stage + "_bucket{route=\"create\",stage=\"core\",le=\"0.1\"}"), m);
    CHECK_MSG(0 == v(total + "_bucket{route=\"create\",outcome=\"core\",le=\"0.03\"}"), m);
    CHECK_MSG(4 == v(total + "_bucket{route=\"create\",outcome=\"core\",le=\"0.1\"}"), m);
    CHECK_MSG(0 == v(stage + "_bucket{route=\"cancel\",stage=\"core\",le=\"0.03\"}"), m);
    CHECK_MSG(1 == v(stage + "_bucket{route=\"cancel\",stage=\"core\",le=\"+Inf\"}"), m);
    CHECK_MSG(v(stage + "_sum{route=\"create\",stage=\"core\"}") >= 0.09, m);
    // the stages of one request add up to at most its total
    const double stages = v(stage + "_sum{route=\"amend\",stage=\"queue\"}") +
        v(stage + "_sum{route=\"amend\",stage=\"core\"}") + v(stage + "_sum{route=\"amend\",stage=\"local\"}");
    CHECK_MSG(stages <= v(total + "_sum{route=\"amend\",outcome=\"core\"}") + 1e-9, m);
    // the local refusals are fast and never in a core series: their window maximum is far below the 30 ms core reply
    CHECK_MSG(v("gateway_order_latency_window_max_seconds{route=\"create\",outcome=\"core\"}") >= 0.03, m);
    CHECK_MSG(v("gateway_order_stage_window_max_seconds{route=\"create\",stage=\"core\"}") >= 0.03, m);
    CHECK_MSG(v("gateway_order_stage_window_max_seconds{route=\"create\",stage=\"core\"}") < 0.1, m);
    CHECK_MSG(v("gateway_order_latency_window_max_seconds{route=\"amend\",outcome=\"local\"}") == 0, m);
    CHECK_MSG(0 == v("gateway_order_latency_anomalies_total"), m);
    // other routes are not in the order series
    CHECK(m.find("route=\"orders_create\",outcome") == std::string::npos);
}

// A core reply whose timestamps are out of order (or missing) is counted as an anomaly and records no stage; the total
// is still recorded.
TEST(routes_order_latency_anomalies)
{
    Rig rig;
    std::atomic<int> mode{ 0 };
    rig.core.hook = [&rig, &mode](const session::Command &c) -> std::optional<session::Outcome> {
        session::Outcome o = rig.core.model(c);
        const std::int64_t now = steadyNowNs();
        if (1 == mode.load())
        {
            o.submittedNs = now;      // completed before it was submitted
            o.completedNs = now - 1000;
        }
        else if (2 == mode.load())
        {
            o.submittedNs = 0;        // no submit time on a reply
            o.completedNs = now;
        }
        else
        {
            o.submittedNs = now;
            o.completedNs = now;
        }
        return o;
    };
    rig.start();
    mode = 1;
    CHECK(201 == rig.call("POST", "/api/v2/orders", LIMIT_BUY, as(7, "an-1")).status);
    mode = 2;
    CHECK(201 == rig.call("POST", "/api/v2/orders", LIMIT_BUY, as(7, "an-2")).status);
    mode = 0;
    CHECK(201 == rig.call("POST", "/api/v2/orders", LIMIT_BUY, as(7, "an-3")).status);
    const std::string m = rig.api->metrics("gateway_");
    CHECK_MSG(2 == metricValue(m, "gateway_order_latency_anomalies_total"), m);
    CHECK_MSG(3 == metricValue(m, "gateway_order_latency_seconds_count{route=\"create\",outcome=\"core\"}"), m);
    CHECK_MSG(1 == metricValue(m, "gateway_order_stage_seconds_count{route=\"create\",stage=\"core\"}"), m);
    CHECK_MSG(1 == metricValue(m, "gateway_order_stage_seconds_count{route=\"create\",stage=\"queue\"}"), m);
}
