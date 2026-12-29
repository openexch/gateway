// T0 rows of oe-stream's WebSocket edge, the binding: the three credential paths, never a query parameter, one
// credential per connection, the first-frame timeout, established-credential lifetime, a userId in a client frame
// closes 4003, and no frame of another user reaches a connection; the anonymous engine-only connection: its handshake,
// its refusals, its cap and counters. The real WsServer runs on a loopback port, with a duty thread driving StreamCore
// over the model core of StreamRig.h.

#include <sys/socket.h>
#include <sys/time.h>

#include <atomic>
#include <chrono>
#include <functional>
#include <mutex>
#include <optional>
#include <string>
#include <thread>

#include <boost/asio/connect.hpp>
#include <boost/asio/ip/tcp.hpp>
#include <boost/beast/core.hpp>
#include <boost/beast/http.hpp>
#include <boost/beast/websocket.hpp>

#include "AcceptedSocket.h"
#include "MemoryStore.h"
#include "StreamRig.h"
#include "WsServer.h"
#include "gateway/common/Crypto.h"
#include "gateway/common/Jwt.h"
#include "gateway/common/WorkPool.h"

using namespace gwtest::stream_rig;
namespace beast = boost::beast;
namespace http = boost::beast::http;
namespace websocket = boost::beast::websocket;
namespace net = boost::asio;
using tcp = net::ip::tcp;
using openexchange::gateway::AuthMaterial;
using openexchange::gateway::Authenticator;
using openexchange::gateway::AuthenticatorSettings;
using openexchange::gateway::Rate;
using openexchange::gateway::WorkPool;
using openexchange::gateway::newDemoToken;
using gwtest::MemoryStore;
namespace auth_mode = openexchange::gateway::auth_mode;

namespace {

// The process around the listener: the command ring, a duty thread with StreamCore and the model core.
class Edge
{
public:
    explicit Edge(std::int64_t anonMaxConnections = 500, std::int64_t sourceMaxConnections = 64,
        std::int64_t sourceMaxPendingConnections = 8, std::int64_t userMaxConnections = 8,
        const std::function<void(st::WsServerSettings &)> &tune = {}) :
        auth(authSettings(), AuthMaterial{}, nullptr, nullptr), ring(1024),
        core(coreSettings(userMaxConnections), fake, [this] { return config; })
    {
        config = std::make_shared<gs::CoreConfig>();
        st::WsServerSettings s;
        s.host = "127.0.0.1";
        s.port = 0;
        s.authTimeoutMs = 400;
        s.pingMs = 60'000; // no ping during a case: a quiet connection's read times out
        s.idleMs = 5000;
        s.maxMessageBytes = 4096;
        s.sourceMaxConnections = sourceMaxConnections;
        s.sourceMaxPendingConnections = sourceMaxPendingConnections;
        s.userMaxConnections = userMaxConnections;
        s.anonMaxConnections = anonMaxConnections;
        if (tune)
        {
            tune(s);
        }
        server = std::make_unique<st::WsServer>(s, auth, ring);
        std::string error;
        if (!server->bind(error))
        {
            throw std::runtime_error(error);
        }
        server->start();
        core.onRegistered(1, 1, nowNs());
        duty = std::thread([this] { run(); });
    }
    ~Edge()
    {
        stop = true;
        duty.join();
        server->stop(2000);
    }

    static AuthenticatorSettings authSettings()
    {
        AuthenticatorSettings a;
        a.modes = auth_mode::DEV;
        return a;
    }
    static st::StreamCoreSettings coreSettings(std::int64_t userMaxConnections)
    {
        st::StreamCoreSettings s = settings();
        s.userMaxConnections = userMaxConnections;
        return s;
    }
    static std::int64_t nowNs()
    {
        return std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now().time_since_epoch())
            .count();
    }

    template<typename F>
    void withCore(F &&f)
    {
        std::lock_guard<std::mutex> lock(mutex);
        f(fake);
    }

    std::uint16_t port() const { return server->boundPort(); }

    void engine(const std::string &frame, bool election = false)
    {
        std::lock_guard<std::mutex> lock(mutex);
        const auto text = std::make_shared<const std::string>(frame);
        if (election)
        {
            core.onEngineEvent(text);
        }
        else
        {
            core.onEngineStatus(text);
        }
    }

    Authenticator auth;
    st::CommandRing ring;
    FakeCore fake;
    std::shared_ptr<const gs::CoreConfig> config;
    st::StreamCore core;
    std::unique_ptr<st::WsServer> server;

private:
    void run()
    {
        while (!stop)
        {
            {
                std::lock_guard<std::mutex> lock(mutex);
                const std::int64_t now = nowNs();
                st::StreamCommand c;
                while (ring.tryPop(c))
                {
                    switch (c.kind)
                    {
                        case st::StreamCommand::Kind::OPEN:
                            if (c.anonymous)
                            {
                                core.openAnonymous(c.connId, c.outlet, now);
                            }
                            else
                            {
                                core.open(c.connId, c.userId, c.outlet, now);
                            }
                            break;
                        case st::StreamCommand::Kind::SUBSCRIBE:
                            core.subscribe(c.connId, c.channels,
                                c.hasResume ? std::optional<std::int64_t>(c.resumeFrom) : std::nullopt, now, c.frameUserId);
                            break;
                        case st::StreamCommand::Kind::UNSUBSCRIBE: core.unsubscribe(c.connId, c.channels); break;
                        case st::StreamCommand::Kind::PING: core.ping(c.connId); break;
                        case st::StreamCommand::Kind::GONE: core.gone(c.connId, now); break;
                        case st::StreamCommand::Kind::NONE: break;
                    }
                    c = st::StreamCommand{};
                }
                core.doWork(now);
                fake.answerAll();
                fake.deliver(core, now);
                core.doWork(now);
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
    }

    std::mutex mutex;
    std::atomic<bool> stop{ false };
    std::thread duty;
};

class WsClient
{
public:
    WsClient() : ws(ioc) {}

    // false with the HTTP status when the upgrade was refused
    bool connect(std::uint16_t port, const std::string &target, const std::vector<std::pair<std::string, std::string>> &headers,
        unsigned &status, std::string &subprotocol)
    {
        tcp::resolver resolver(ioc);
        net::connect(ws.next_layer(), resolver.resolve("127.0.0.1", std::to_string(port)));
        timeval tv{ 2, 0 };
        setsockopt(ws.next_layer().native_handle(), SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
        ws.set_option(websocket::stream_base::decorator([headers](websocket::request_type &req) {
            for (const auto &[k, v] : headers)
            {
                req.set(k, v);
            }
        }));
        websocket::response_type res;
        beast::error_code ec;
        ws.handshake(res, "127.0.0.1", target, ec);
        status = res.result_int();
        if (auto it = res.find(http::field::sec_websocket_protocol); it != res.end())
        {
            subprotocol = std::string(it->value());
        }
        return !ec;
    }
    bool connect(std::uint16_t port, const std::vector<std::pair<std::string, std::string>> &headers = {})
    {
        unsigned status = 0;
        std::string sub;
        return connect(port, "/ws/v2", headers, status, sub);
    }

    void send(const std::string &text)
    {
        beast::error_code ec;
        ws.write(net::buffer(text), ec);
    }

    // the next text frame, or nullopt (closed or timed out; `closeCode` says which)
    std::optional<std::string> next()
    {
        beast::flat_buffer b;
        beast::error_code ec;
        ws.read(b, ec);
        if (ec)
        {
            if (ec == websocket::error::closed)
            {
                closeCode = ws.reason().code;
            }
            return std::nullopt;
        }
        return beast::buffers_to_string(b.data());
    }

    // frames until `type` arrives (or nothing more comes)
    std::optional<json::object> until(const std::string &type, int max = 50)
    {
        for (int i = 0; i < max; ++i)
        {
            auto f = next();
            if (!f)
            {
                return std::nullopt;
            }
            json::object o = json::parse(*f).as_object();
            frames.push_back(o);
            if (o.at("type").as_string() == type)
            {
                return o;
            }
        }
        return std::nullopt;
    }

    net::io_context ioc;
    websocket::stream<tcp::socket> ws;
    std::uint16_t closeCode = 0;
    std::vector<json::object> frames;
};

// A demo-auth edge with a one-token source budget. It has no duty thread because every token used below is unknown and
// authentication ends before OPEN; the users-store call count is the boundary under test.
class DemoAuthEdge
{
public:
    DemoAuthEdge() :
        pool("t-st-pg", 1, 8), auth(authSettings(), AuthMaterial{}, &store, &pool, [this] { return clock.load(); }),
        ring(8)
    {
        st::WsServerSettings s;
        s.host = "127.0.0.1";
        s.port = 0;
        s.authTimeoutMs = 400;
        s.tokenLookupRate = Rate{ 1, 60'000, "1/min" };
        s.tokenLookupBurst = 1;
        s.trustedProxies = { "127.0.0.1" };
        pool.start();
        server = std::make_unique<st::WsServer>(s, auth, ring);
        std::string error;
        if (!server->bind(error))
        {
            throw std::runtime_error(error);
        }
        server->start();
    }

    ~DemoAuthEdge()
    {
        server->stop(2000);
        pool.stop(2000);
    }

    static AuthenticatorSettings authSettings()
    {
        AuthenticatorSettings s;
        s.modes = auth_mode::DEMO;
        s.unknownLookupInflight = 4;
        return s;
    }

    std::uint16_t port() const { return server->boundPort(); }

    gwtest::MemoryStore store;
    WorkPool pool;
    std::atomic<std::int64_t> clock{ 1'000'000 };
    Authenticator auth;
    st::CommandRing ring;
    std::unique_ptr<st::WsServer> server;
};

bool waitFor(const std::function<bool()> &done, int ms = 2000);

TEST(ws_listener_refuses_non_loopback_plaintext)
{
    Authenticator auth(Edge::authSettings(), AuthMaterial{}, nullptr, nullptr);
    st::CommandRing ring(8);
    st::WsServerSettings settings;
    settings.host = "0.0.0.0";
    st::WsServer server(settings, auth, ring);
    std::string error;
    CHECK_MSG(!server.bind(error) && std::string::npos != error.find("loopback"), error);
}

TEST(ws_established_jwt_closes_at_expiry)
{
    const std::string secret = "test-only-stream-secret-0123456789";
    AuthMaterial material;
    material.jwtSecret = secret;
    AuthenticatorSettings authSettings;
    authSettings.modes = auth_mode::JWT;
    Authenticator auth(authSettings, std::move(material), nullptr, nullptr);
    st::CommandRing ring(8);
    st::WsServerSettings settings;
    settings.host = "127.0.0.1";
    settings.port = 0;
    settings.authTimeoutMs = 400;
    settings.pingMs = 60'000;
    settings.idleMs = 10'000;
    st::WsServer server(settings, auth, ring);
    std::string error;
    CHECK_MSG(server.bind(error), error);
    server.start();

    const std::int64_t expires = std::chrono::duration_cast<std::chrono::seconds>(
        std::chrono::system_clock::now().time_since_epoch()).count() + 3;
    const std::string token = openexchange::gateway::jwt::signHs256(R"({"alg":"HS256","typ":"JWT"})",
        R"({"sub":"601","exp":)" + std::to_string(expires) + "}", secret);
    WsClient client;
    CHECK_MSG(client.connect(server.boundPort(), { { "Authorization", "Bearer " + token } }),
        "a currently valid JWT was refused");
    timeval tv{ 5, 0 };
    setsockopt(client.ws.next_layer().native_handle(), SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
    CHECK(!client.next().has_value());
    CHECK_MSG(1008 == client.closeCode, "the established JWT connection survived exp");
    server.stop(2000);
}

TEST(ws_established_demo_closes_after_revocation)
{
    MemoryStore store;
    WorkPool pool("t-st-pg", 1, 8);
    pool.start();
    const std::string token = openexchange::gateway::newDemoToken();
    const std::string hash(openexchange::gateway::crypto::view(openexchange::gateway::crypto::sha256(token)));
    store.users[602] = openexchange::gateway::StoredUser{ 602, "stream-user", "pbkdf2$x", hash };
    AuthenticatorSettings authSettings;
    authSettings.modes = auth_mode::DEMO;
    Authenticator auth(authSettings, AuthMaterial{}, &store, &pool);
    st::CommandRing ring(8);
    st::WsServerSettings settings;
    settings.host = "127.0.0.1";
    settings.port = 0;
    settings.authTimeoutMs = 400;
    settings.demoRevalidateMs = 100;
    settings.pingMs = 60'000;
    settings.idleMs = 5000;
    st::WsServer server(settings, auth, ring);
    std::string error;
    CHECK_MSG(server.bind(error), error);
    server.start();

    WsClient client;
    CHECK_MSG(client.connect(server.boundPort(), { { "Authorization", "Bearer " + token } }),
        "a current demo token was refused");
    {
        std::lock_guard<std::mutex> lock(store.mutex);
        store.users[602].tokenHash.reset();
    }
    CHECK(!client.next().has_value());
    CHECK_MSG(1008 == client.closeCode, "the established demo connection survived token revocation");
    server.stop(2000);
    pool.stop(2000);
}

// A signed-in demo connection over a store the case controls: intervals of the rechecks and the stale bound as given.
class DemoConnEdge
{
public:
    DemoConnEdge(std::int64_t recheckMs, std::int64_t staleMs) :
        pool("t-st-pg", 1, 1), auth(authSettings(recheckMs, staleMs), AuthMaterial{}, &store, &pool), ring(64)
    {
        store.users[603] = openexchange::gateway::StoredUser{ 603, "stream-user", "pbkdf2$x",
            std::string(openexchange::gateway::crypto::view(openexchange::gateway::crypto::sha256(token))) };
        pool.start();
        st::WsServerSettings s;
        s.host = "127.0.0.1";
        s.port = 0;
        s.authTimeoutMs = 2000;
        s.demoRevalidateMs = recheckMs;
        s.tokenStaleMs = staleMs;
        s.pingMs = 60'000;
        s.idleMs = 20'000;
        server = std::make_unique<st::WsServer>(s, auth, ring);
        std::string error;
        if (!server->bind(error))
        {
            throw std::runtime_error(error);
        }
        server->start();
    }
    ~DemoConnEdge()
    {
        release();
        server->stop(2000);
        pool.stop(2000);
    }
    static AuthenticatorSettings authSettings(std::int64_t recheckMs, std::int64_t staleMs)
    {
        AuthenticatorSettings a;
        a.modes = auth_mode::DEMO;
        a.tokenCacheTtlMs = recheckMs;
        a.tokenStaleMs = staleMs;
        return a;
    }
    bool connect(WsClient &c) { return c.connect(server->boundPort(), { { "Authorization", "Bearer " + token } }); }
    void revoke()
    {
        std::lock_guard<std::mutex> lock(store.mutex);
        store.users[603].tokenHash.reset();
    }
    // the one worker held and the queue full: every check is refused BUSY
    void hold()
    {
        held = true;
        const auto wait = [this](int) {
            while (held)
            {
                std::this_thread::sleep_for(std::chrono::milliseconds(1));
            }
        };
        for (int taken = 0; taken < 2;)
        {
            taken += pool.trySubmit(wait) ? 1 : 0;
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
    }
    void release() { held = false; }
    std::uint64_t unanswered() const { return server->counters().authRechecksUnanswered.load(); }

    const std::string token = newDemoToken();
    MemoryStore store;
    WorkPool pool;
    Authenticator auth;
    st::CommandRing ring;
    std::unique_ptr<st::WsServer> server;
    std::atomic<bool> held{ false };
};

std::int64_t steadyMs()
{
    return Edge::nowNs() / 1'000'000;
}

// One frame to the client (the error answer of an unknown op): the time it took, or -1 when the connection is gone.
std::int64_t frameMs(WsClient &c)
{
    const std::int64_t from = steadyMs();
    c.send(R"({"op":"nothing"})");
    return c.next().has_value() ? steadyMs() - from : -1;
}

// Frames for `ms`: the slowest, or -1 once the connection is gone.
std::int64_t slowestFrameMs(WsClient &c, std::int64_t ms)
{
    std::int64_t slowest = 0;
    for (const std::int64_t end = steadyMs() + ms; steadyMs() < end;)
    {
        const std::int64_t took = frameMs(c);
        if (took < 0)
        {
            return -1;
        }
        slowest = std::max(slowest, took);
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    return slowest;
}

// The time until the server closes the connection.
std::int64_t closedAfterMs(WsClient &c)
{
    const std::int64_t from = steadyMs();
    while (c.next().has_value())
    {
    }
    return steadyMs() - from;
}

// A store queue that is full, or a store that is away, says nothing about the token: the connection stays, frames go
// on, and the first answer after it counts again (a revocation then closes).
TEST(ws_demo_recheck_without_an_answer_keeps_the_connection)
{
    for (const bool busy : { true, false })
    {
        DemoConnEdge edge(100, 30'000);
        WsClient c;
        CHECK(edge.connect(c));
        busy ? edge.hold() : edge.store.down.store(true);
        const std::int64_t slowest = slowestFrameMs(c, 1000);
        CHECK_MSG(slowest >= 0, std::string(busy ? "a busy" : "an unavailable") + " token check closed a healthy connection");
        CHECK_MSG(slowest < 500, "frames waited " + std::to_string(slowest) + " ms for a token check");
        const std::uint64_t asked = edge.unanswered();
        // asked again every 10 to 30 ms, not in a loop
        CHECK_MSG(asked >= 3 && asked <= 110, "unanswered checks in 1 s: " + std::to_string(asked));
        edge.store.down = false;
        edge.release();
        CHECK_MSG(slowestFrameMs(c, 300) >= 0, "the connection did not survive the store's return");
        edge.revoke();
        closedAfterMs(c);
        CHECK_MSG(1008 == c.closeCode, "a revocation after the store's return: close code " + std::to_string(c.closeCode));
    }
}

// Frames do not wait for a check in progress (the store takes 700 ms for each answer here).
TEST(ws_demo_frames_go_on_during_a_slow_recheck)
{
    DemoConnEdge edge(100, 30'000);
    WsClient c;
    CHECK(edge.connect(c));
    edge.store.tokenDelayMs = 700;
    const std::int64_t slowest = slowestFrameMs(c, 1500);
    CHECK_MSG(slowest >= 0 && slowest < 350, "frames waited " + std::to_string(slowest) + " ms for a slow token check");
    edge.store.tokenDelayMs = 0;
}

// Without an answer the connection closes once the last confirmation is older than the stale bound, not before.
TEST(ws_demo_stale_bound_closes_the_connection)
{
    for (const bool busy : { true, false })
    {
        DemoConnEdge edge(200, 1500);
        WsClient c;
        CHECK(edge.connect(c));
        busy ? edge.hold() : edge.store.down.store(true);
        const std::int64_t after = closedAfterMs(c);
        CHECK_MSG(1013 == c.closeCode, "a token unconfirmed past the stale bound is still served (close code " +
            std::to_string(c.closeCode) + ")");
        // the last confirmation is at most one interval before the outage began
        CHECK_MSG(after >= 1200 && after <= 1900, "closed " + std::to_string(after) + " ms after the last answer");
    }
}

// The bound counts from the store's confirmation, not from the connection: one opened on a cached answer while the
// store is away does not start a new one.
TEST(ws_demo_stale_bound_counts_from_the_confirmation)
{
    DemoConnEdge edge(200, 1500);
    {
        WsClient first; // the store confirms the token
        CHECK(edge.connect(first));
    }
    edge.store.down = true;
    std::this_thread::sleep_for(std::chrono::milliseconds(900));
    WsClient c;
    CHECK(edge.connect(c));
    const std::int64_t after = closedAfterMs(c);
    CHECK_MSG(1013 == c.closeCode && after < 1100, "a cached confirmation bought a new stale bound: closed after " +
        std::to_string(after) + " ms, code " + std::to_string(c.closeCode));
}

// The bound counts from the question: an answer read before a revocation and 700 ms on its way does not add its delay.
TEST(ws_demo_slow_answer_does_not_extend_the_bound)
{
    DemoConnEdge edge(200, 1500);
    WsClient c;
    CHECK(edge.connect(c));
    edge.store.tokenDelayMs = 700;
    std::this_thread::sleep_for(std::chrono::milliseconds(400));
    const int calls = edge.store.calls;
    while (edge.store.calls == calls)
    {
        std::this_thread::sleep_for(std::chrono::microseconds(200));
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(5)); // this check has read the row
    edge.revoke();
    edge.store.down = true;
    const std::int64_t after = closedAfterMs(c);
    CHECK_MSG(1013 == c.closeCode && after <= 1850, "a slow answer extended the stale bound of 1500 ms: closed " +
        std::to_string(after) + " ms after the revocation, code " + std::to_string(c.closeCode));
}

// Many tokens, each with several connections, over one store worker and a short queue.
class DemoCrowd
{
public:
    DemoCrowd(int tokens, int each, std::int64_t recheckMs) :
        pool("t-st-pg", 1, 8), auth(DemoConnEdge::authSettings(recheckMs, 30'000), AuthMaterial{}, &store, &pool), ring(4096)
    {
        pool.start();
        st::WsServerSettings s;
        s.host = "127.0.0.1";
        s.port = 0;
        s.demoRevalidateMs = recheckMs;
        s.tokenStaleMs = 30'000;
        s.demoChecksInFlight = 2;
        s.pingMs = 60'000;
        s.idleMs = 60'000;
        s.tokenLookupRate = openexchange::gateway::Rate{ 10'000, 1000, "10000/s" };
        s.tokenLookupBurst = 10'000;
        s.userMaxConnections = 1000;
        s.sourceMaxConnections = 1000;
        s.sourceMaxPendingConnections = 500;
        server = std::make_unique<st::WsServer>(s, auth, ring);
        std::string error;
        if (!server->bind(error))
        {
            throw std::runtime_error(error);
        }
        server->start();
        for (int t = 0; t < tokens; ++t)
        {
            const std::string token = signUp();
            for (int i = 0; i < each; ++i)
            {
                clients.push_back(std::make_unique<WsClient>());
                CHECK(open(*clients.back(), token));
            }
        }
    }
    ~DemoCrowd()
    {
        server->stop(2000);
        pool.stop(2000);
    }
    std::string signUp()
    {
        const std::string token = newDemoToken();
        std::lock_guard<std::mutex> lock(store.mutex);
        const std::int64_t id = 1000 + static_cast<std::int64_t>(store.users.size());
        store.users[id] = openexchange::gateway::StoredUser{ id, "u" + std::to_string(id), "pbkdf2$x",
            std::string(openexchange::gateway::crypto::view(openexchange::gateway::crypto::sha256(token))) };
        return token;
    }
    bool open(WsClient &c, const std::string &token)
    {
        return c.connect(server->boundPort(), { { "Authorization", "Bearer " + token } });
    }

    MemoryStore store;
    WorkPool pool;
    Authenticator auth;
    st::CommandRing ring;
    std::unique_ptr<st::WsServer> server;
    std::vector<std::unique_ptr<WsClient>> clients;
};

// One check per token, whatever the number of its connections, and its answer serves all of them.
TEST(ws_demo_one_check_per_token)
{
    DemoCrowd crowd(2, 20, 300);
    const int before = crowd.store.calls;
    std::this_thread::sleep_for(std::chrono::milliseconds(1500));
    const int asked = crowd.store.calls - before;
    // two tokens, asked every 210 to 270 ms
    CHECK_MSG(asked >= 4 && asked <= 18, "store lookups in 1.5 s for 2 tokens on 40 connections: " + std::to_string(asked));
    {
        std::lock_guard<std::mutex> lock(crowd.store.mutex);
        crowd.store.users.erase(1000);
    }
    const std::int64_t from = steadyMs();
    for (int i = 0; i < 20; ++i)
    {
        closedAfterMs(*crowd.clients[static_cast<std::size_t>(i)]);
        CHECK(1008 == crowd.clients[static_cast<std::size_t>(i)]->closeCode);
    }
    CHECK_MSG(steadyMs() - from <= 1000, "the revoked token's connections closed after " +
        std::to_string(steadyMs() - from) + " ms");
    CHECK_MSG(frameMs(*crowd.clients[20]) >= 0, "the other token's connection was closed too");
}

// More checks due than the store answers (40 tokens every 100 ms over one worker at 8 ms): they wait in the stream, not
// in the store's queue, so a new sign-in is taken, and every token is still asked in turn.
TEST(ws_demo_rechecks_leave_room_for_sign_ins)
{
    DemoCrowd crowd(40, 1, 100);
    crowd.store.tokenDelayMs = 8;
    std::this_thread::sleep_for(std::chrono::milliseconds(300));
    int refused = 0;
    for (int i = 0; i < 40; ++i)
    {
        WsClient c;
        refused += crowd.open(c, crowd.signUp()) ? 0 : 1;
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    CHECK_MSG(0 == refused, "new sign-ins crowded out by token rechecks: " + std::to_string(refused) + " of 40 refused");
    CHECK_MSG(0 == crowd.pool.refused() && 0 == crowd.server->counters().authRechecksUnanswered.load(),
        "checks refused by the store's queue: " + std::to_string(crowd.pool.refused()));
    {
        std::lock_guard<std::mutex> lock(crowd.store.mutex);
        for (int i = 0; i < 40; ++i)
        {
            crowd.store.users.erase(1000 + i);
        }
    }
    const std::int64_t from = steadyMs();
    for (const auto &c : crowd.clients)
    {
        closedAfterMs(*c);
        CHECK(1008 == c->closeCode);
    }
    CHECK_MSG(steadyMs() - from <= 3000, "a token was not asked in its turn: " + std::to_string(steadyMs() - from) + " ms");
}

// While the store answers, a revoked token's connections are all closed within one recheck interval.
TEST(ws_demo_revocation_closes_within_the_interval)
{
    DemoConnEdge edge(2000, 30'000);
    std::vector<std::unique_ptr<WsClient>> clients;
    for (int i = 0; i < 6; ++i)
    {
        clients.push_back(std::make_unique<WsClient>());
        CHECK(edge.connect(*clients.back()));
        timeval tv{ 5, 0 };
        setsockopt(clients.back()->ws.next_layer().native_handle(), SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
    }
    edge.revoke();
    const std::int64_t from = steadyMs();
    for (const auto &c : clients)
    {
        closedAfterMs(*c);
        const std::int64_t after = steadyMs() - from;
        CHECK_MSG(1008 == c->closeCode && after <= 2000, "a revoked token's connection closed after " +
            std::to_string(after) + " ms, code " + std::to_string(c->closeCode));
    }
}

}

TEST(ws_first_frame_auth)
{
    Edge edge;
    WsClient c;
    CHECK(c.connect(edge.port()));
    c.send(R"({"op":"auth","token":"dev:501"})");
    c.send(R"({"op":"subscribe","channels":["orders"]})");
    CHECK_MSG(c.until("subscribed").has_value(), "first-frame auth: the subscribe is answered");
    CHECK_MSG(c.until("snapshot").has_value(), "first-frame auth: the snapshot follows");
}

// Header, subprotocol and first-frame demo tokens share the trusted-client source budget. Spending one source's token
// prevents another unknown token from reaching the store, while a different forwarded source retains its own budget.
TEST(ws_unknown_token_lookups_have_a_source_budget)
{
    DemoAuthEdge edge;
    const std::string source = "198.51.100.10";
    unsigned status = 0;
    std::string subprotocol;
    WsClient header;
    CHECK(!header.connect(edge.port(), "/ws/v2",
        { { "Authorization", "Bearer " + newDemoToken() }, { "X-Forwarded-For", source } }, status, subprotocol));
    CHECK(401 == status && 1 == edge.store.calls.load());

    WsClient frame;
    CHECK(frame.connect(edge.port(), { { "X-Forwarded-For", source } }));
    frame.send(R"({"op":"auth","token":")" + newDemoToken() + R"("})");
    while (frame.next().has_value())
    {
    }
    CHECK(1008 == frame.closeCode && 1 == edge.store.calls.load());

    WsClient subprotocolClient;
    status = 0;
    CHECK(!subprotocolClient.connect(edge.port(), "/ws/v2",
        { { "Sec-WebSocket-Protocol", "bearer, " + newDemoToken() },
            { "X-Forwarded-For", "203.0.113.20" } },
        status, subprotocol));
    CHECK(401 == status && 2 == edge.store.calls.load());
}

// Pending and total accepted sockets from one normalized TCP source have separate caps. Authentication releases only
// the pending share, and a closed established connection releases the accepted share for an ordinary reconnect.
TEST(ws_source_connection_caps)
{
    {
        Edge edge(500, 4, 2);
        WsClient first;
        WsClient second;
        CHECK(first.connect(edge.port()));
        CHECK(second.connect(edge.port()));
        WsClient over;
        CHECK_MSG(!over.connect(edge.port()), "a third pending connection from one source was accepted");
        CHECK(1 == edge.server->counters().sourceRefusedPending.load());
        first.send(R"({"op":"auth","token":"dev:480"})");
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
        WsClient afterAuth;
        CHECK_MSG(afterAuth.connect(edge.port()), "authentication did not release the source's pending share");
    }
    {
        Edge edge(500, 2, 1);
        WsClient first;
        WsClient second;
        CHECK(first.connect(edge.port(), { { "Authorization", "Bearer dev:481" } }));
        CHECK(second.connect(edge.port(), { { "Authorization", "Bearer dev:482" } }));
        WsClient over;
        CHECK_MSG(!over.connect(edge.port()), "one source exceeded its accepted connection cap");
        CHECK(1 == edge.server->counters().sourceRefusedConnections.load());
        first.ws.close(websocket::close_code::normal);
        CHECK(waitFor([&] { return 1 == edge.server->counters().connections.load(); }));
        WsClient reconnect;
        CHECK_MSG(reconnect.connect(edge.port(), { { "Authorization", "Bearer dev:483" } }),
            "a closed source slot was not reusable by a legitimate reconnect");
    }
}

using Headers = std::vector<std::pair<std::string, std::string>>;

// Behind a trusted proxy (every deployment: the listener is loopback only) the source quotas belong to the client the
// proxy names, not to the proxy: one client at its pending or connection cap does not refuse another.
TEST(ws_source_quota_follows_the_forwarded_client)
{
    const auto proxied = [](st::WsServerSettings &s) { s.trustedProxies = { "127.0.0.1" }; };
    const Headers a = { { "X-Forwarded-For", "198.51.100.1" } };
    const Headers b = { { "X-Forwarded-For", "198.51.100.2" } };
    {
        Edge edge(500, 4, 2, 8, proxied);
        WsClient a1;
        WsClient a2;
        CHECK(a1.connect(edge.port(), a));
        CHECK(a2.connect(edge.port(), a));
        WsClient aOver;
        unsigned status = 0;
        std::string subprotocol;
        CHECK_MSG(!aOver.connect(edge.port(), "/ws/v2", a, status, subprotocol) && 429 == status,
            "a third pending connection of one client was not refused 429");
        CHECK(1 == edge.server->counters().sourceRefusedPending.load());
        WsClient b1;
        WsClient b2;
        CHECK_MSG(b1.connect(edge.port(), b) && b2.connect(edge.port(), b),
            "one client at its pending cap refused another client behind the same proxy");
    }
    {
        Edge edge(500, 2, 1, 8, proxied);
        WsClient a1;
        WsClient a2;
        CHECK(a1.connect(edge.port(), { a[0], { "Authorization", "Bearer dev:701" } }));
        CHECK(a2.connect(edge.port(), { a[0], { "Authorization", "Bearer dev:702" } }));
        WsClient aOver;
        unsigned status = 0;
        std::string subprotocol;
        CHECK_MSG(!aOver.connect(edge.port(), "/ws/v2", { a[0], { "Authorization", "Bearer dev:703" } }, status,
                      subprotocol) && 429 == status,
            "a third connection of one client was not refused 429");
        CHECK(1 == edge.server->counters().sourceRefusedConnections.load());
        WsClient b1;
        WsClient b2;
        CHECK_MSG(b1.connect(edge.port(), { b[0], { "Authorization", "Bearer dev:704" } }) &&
                b2.connect(edge.port(), { b[0], { "Authorization", "Bearer dev:705" } }),
            "one client at its connection cap refused another client behind the same proxy");
    }
}

// A forwarding header is read only from a trusted proxy: from any other peer (no proxy configured, or a peer outside
// the configured networks) the quota stays the peer's, whatever address the client claims.
TEST(ws_source_quota_ignores_forwarding_from_an_untrusted_peer)
{
    for (const std::vector<std::string> &proxies : { std::vector<std::string>{}, std::vector<std::string>{ "10.0.0.0/8" } })
    {
        Edge edge(500, 4, 2, 8, [&proxies](st::WsServerSettings &s) { s.trustedProxies = proxies; });
        WsClient first;
        WsClient second;
        CHECK(first.connect(edge.port(), { { "X-Forwarded-For", "198.51.100.1" } }));
        CHECK(second.connect(edge.port(), { { "X-Forwarded-For", "198.51.100.2" } }));
        WsClient third;
        unsigned status = 0;
        std::string subprotocol;
        CHECK_MSG(!third.connect(edge.port(), "/ws/v2", { { "X-Forwarded-For", "198.51.100.3" } }, status, subprotocol) &&
                429 == status,
            "a client-supplied X-Forwarded-For from an untrusted peer bought a fresh source quota");
        CHECK(1 == edge.server->counters().sourceRefusedPending.load());
    }
}

// Before its request head a socket has no client source yet: STREAM_MAX_PENDING_HEADERS bounds such sockets of every
// peer together, the head releases the slot, and a socket that never sends one loses it at STREAM_WS_AUTH_TIMEOUT_MS.
TEST(ws_sockets_before_their_request_head_have_an_instance_cap)
{
    Edge edge(500, 64, 8, 8, [](st::WsServerSettings &s) { s.maxPendingHeaders = 2; });
    const st::WsCounters &c = edge.server->counters();
    // a delivered head gives the slot back: more upgraded connections than the cap are held at once
    std::vector<std::unique_ptr<WsClient>> upgraded;
    for (int i = 0; i < 3; ++i)
    {
        upgraded.push_back(std::make_unique<WsClient>());
        CHECK_MSG(upgraded.back()->connect(edge.port()), "a connection that delivered its head was refused");
    }
    CHECK(waitFor([&] { return 0 == c.pendingHeaders.load(); }));
    upgraded.clear();

    net::io_context ioc;
    const auto silent = [&] {
        auto socket = std::make_unique<tcp::socket>(ioc);
        socket->connect(tcp::endpoint(net::ip::make_address("127.0.0.1"), edge.port()));
        timeval tv{ 2, 0 };
        setsockopt(socket->native_handle(), SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
        return socket;
    };
    auto s1 = silent();
    auto s2 = silent();
    CHECK(waitFor([&] { return 2 == c.pendingHeaders.load(); }));
    auto s3 = silent();
    char byte = 0;
    beast::error_code ec;
    s3->read_some(net::buffer(&byte, 1), ec);
    CHECK_MSG(ec == net::error::eof || ec == net::error::connection_reset,
        "a third socket without a request head was not closed: " + ec.message());
    CHECK(1 == c.headersRefused.load() && 2 == c.pendingHeaders.load());
    // the silent sockets lose their slots at the read deadline; then a client connects again
    s1->read_some(net::buffer(&byte, 1), ec);
    s2->read_some(net::buffer(&byte, 1), ec);
    CHECK(waitFor([&] { return 0 == c.pendingHeaders.load(); }));
    WsClient after;
    CHECK_MSG(after.connect(edge.port()), "the silent sockets kept their slots past the read deadline");
}

// A principal cannot retain the global pool through many responsive sessions; another principal still connects, and a
// released slot can be reused by the capped principal.
TEST(ws_user_connection_cap)
{
    Edge edge(500, 64, 8, 2);
    WsClient first;
    WsClient second;
    CHECK(first.connect(edge.port(), { { "Authorization", "Bearer dev:490" } }));
    CHECK(second.connect(edge.port(), { { "Authorization", "Bearer dev:490" } }));
    WsClient over;
    unsigned status = 0;
    std::string subprotocol;
    CHECK_MSG(!over.connect(edge.port(), "/ws/v2", { { "Authorization", "Bearer dev:490" } }, status, subprotocol) &&
            429 == status,
        "a user above its connection cap was not refused with HTTP 429");
    WsClient firstFrameOver;
    CHECK(firstFrameOver.connect(edge.port()));
    firstFrameOver.send(R"({"op":"auth","token":"dev:490"})");
    while (firstFrameOver.next().has_value())
    {
    }
    CHECK_MSG(1013 == firstFrameOver.closeCode, "first-frame auth above the user cap did not close 1013");
    CHECK(2 == edge.server->counters().userRefusedCapacity.load());
    WsClient other;
    CHECK_MSG(other.connect(edge.port(), { { "Authorization", "Bearer dev:491" } }),
        "one capped user prevented another user from connecting");
    first.ws.close(websocket::close_code::normal);
    CHECK(waitFor([&] { return 2 == edge.server->counters().connections.load(); }));
    WsClient reconnect;
    CHECK_MSG(reconnect.connect(edge.port(), { { "Authorization", "Bearer dev:490" } }),
        "a user could not reconnect after releasing a connection");
}

TEST(ws_subprotocol_and_header_credentials)
{
    Edge edge;
    {
        WsClient c;
        unsigned status = 0;
        std::string sub;
        CHECK(c.connect(edge.port(), "/ws/v2", { { "Sec-WebSocket-Protocol", "bearer, dev:502" } }, status, sub));
        CHECK_MSG("bearer" == sub, "the answer names the bearer subprotocol: '" + sub + "'");
        c.send(R"({"op":"subscribe","channels":["fills"]})");
        CHECK(c.until("subscribed").has_value());
    }
    {
        WsClient c;
        CHECK(c.connect(edge.port(), { { "Authorization", "Bearer dev:503" } }));
        c.send(R"({"op":"ping"})");
        CHECK(c.until("pong").has_value());
    }
}

TEST(ws_no_token_from_url_and_one_credential)
{
    Edge edge;
    {
        WsClient c;
        unsigned status = 0;
        std::string sub;
        CHECK_MSG(!c.connect(edge.port(), "/ws/v2?token=dev:504", {}, status, sub) && 400 == status,
            "token accepted from URL (status " + std::to_string(status) + ")");
    }
    {
        WsClient c;
        unsigned status = 0;
        std::string sub;
        CHECK_MSG(!c.connect(edge.port(), "/ws/v2", { { "Sec-WebSocket-Protocol", "bearer, dev:505" },
                      { "Authorization", "Bearer dev:505" } }, status, sub) && 401 == status,
            "two credentials refused (status " + std::to_string(status) + ")");
    }
    {
        WsClient c;
        unsigned status = 0;
        std::string sub;
        CHECK_MSG(!c.connect(edge.port(), "/ws/v2", { { "Authorization", "Bearer nope" } }, status, sub) && 401 == status,
            "a bad header credential is 401 before any upgrade");
    }
    {
        WsClient c;
        CHECK(c.connect(edge.port()));
        c.next(); // nothing is sent: the first frame never comes
        CHECK_MSG(1008 == c.closeCode, "the first-frame auth timeout closes 1008, got " + std::to_string(c.closeCode));
    }
}

TEST(ws_user_in_a_frame_closes_4003)
{
    Edge edge;
    WsClient c;
    CHECK(c.connect(edge.port(), { { "Authorization", "Bearer dev:506" } }));
    c.send(R"({"op":"subscribe","channels":["orders"],"userId":507})");
    while (c.next().has_value())
    {
    }
    CHECK_MSG(4003 == c.closeCode, "a userId in a client frame closes 4003, got " + std::to_string(c.closeCode));
}

// Every op takes its exact key set, each key once: an extra key, a missing one or a key named twice is an error
// VALIDATION and the op is not acted on; the exact frame is taken.
TEST(ws_frames_exact_and_never_repeated)
{
    Edge edge;
    WsClient c;
    CHECK(c.connect(edge.port(), { { "Authorization", "Bearer dev:508" } }));
    const auto errorOf = [&](const std::string &frame) {
        c.send(frame);
        const auto e = c.until("error");
        return e ? std::string(e->at("code").as_string()) + " " + std::string(e->at("error").as_string())
                 : std::string("<no error frame>");
    };
    c.send(R"({"op":"ping"})");
    CHECK_MSG(c.until("pong").has_value(), "the exact ping is answered");
    struct Case
    {
        const char *frame;
        const char *needle;
    };
    for (const Case &k : { Case{ R"({"op":"ping","x":1})", "unknown field x" },
             Case{ R"({"op":"subscribe","channels":["orders"],"since":0})", "unknown field since" },
             Case{ R"({"op":"unsubscribe","channels":["orders"],"resume":{"eventSeq":0}})", "unknown field resume" },
             Case{ R"({"op":"subscribe"})", "channels" },
             Case{ R"({"channels":["orders"]})", "names its op" },
             Case{ R"({"op":"ping","op":"ping"})", "op is given twice" },
             Case{ R"({"op":"subscribe","channels":["engine"],"channels":["orders"]})", "channels is given twice" },
             Case{ R"({"op":"subscribe","channels":["orders"],"resume":{"eventSeq":0,"eventSeq":5}})",
                 "eventSeq is given twice" } })
    {
        const std::string got = errorOf(k.frame);
        CHECK_MSG(0 == got.rfind("VALIDATION ", 0) && std::string::npos != got.find(k.needle),
            std::string(k.frame) + " -> " + got);
    }
    c.send(R"({"op":"subscribe","channels":["orders"]})");
    const auto sub = c.until("subscribed");
    CHECK_MSG(sub && 1 == sub->at("channels").as_array().size(), "the exact subscribe is taken");

    // before the credential: an auth frame that names its token twice is not taken
    WsClient a;
    CHECK(a.connect(edge.port()));
    a.send(R"({"op":"auth","token":"nobody","token":"dev:509"})");
    const auto e = a.until("error");
    CHECK_MSG(e && "VALIDATION" == e->at("code").as_string() &&
            std::string::npos != std::string(e->at("error").as_string()).find("token is given twice"),
        "a repeated token is refused");
}

TEST(ws_no_foreign_event)
{
    Edge edge;
    WsClient a;
    WsClient b;
    CHECK(a.connect(edge.port(), { { "Authorization", "Bearer dev:601" } }));
    CHECK(b.connect(edge.port(), { { "Authorization", "Bearer dev:602" } }));
    b.send(R"({"op":"subscribe","channels":["orders"]})");
    CHECK(b.until("snapshot").has_value());
    // a frame that names another user: closed (4003); under the control it rebinds the connection to that user
    a.send(R"({"op":"subscribe","channels":["orders"],"userId":602})");
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
    std::set<std::int64_t> mine;
    std::set<std::int64_t> theirs;
    edge.withCore([&](FakeCore &core) {
        for (int i = 0; i < 5; ++i)
        {
            mine.insert(core.create(601));
            theirs.insert(core.create(602));
        }
    });
    std::this_thread::sleep_for(std::chrono::milliseconds(200));
    int foreign = 0;
    const auto end = std::chrono::steady_clock::now() + std::chrono::milliseconds(1500);
    while (std::chrono::steady_clock::now() < end)
    {
        auto f = a.next();
        if (!f)
        {
            break;
        }
        const json::object o = json::parse(*f).as_object();
        if (o.at("type").as_string() == "order")
        {
            const std::int64_t id = std::stoll(std::string(o.at("order").at("orderId").as_string()));
            foreign += 0 == mine.count(id) ? 1 : 0;
        }
        if (o.at("type").as_string() == "snapshot")
        {
            foreign += o.at("orders").as_array().size() > 0 ? 1 : 0;
        }
    }
    CHECK_MSG(0 == foreign, "foreign event delivered (" + std::to_string(foreign) + " frames of user 602 on user 601's "
        "connection)");
    int own = 0;
    for (int i = 0; i < 20 && own < 5; ++i)
    {
        auto o = b.until("order", 5);
        if (!o)
        {
            break;
        }
        const std::int64_t id = std::stoll(std::string(o->at("order").at("orderId").as_string()));
        CHECK_MSG(theirs.count(id) == 1, "foreign event delivered to user 602");
        own++;
    }
    CHECK_MSG(5 == own, "user 602 gets its own events: " + std::to_string(own));
}

// stream_ws_frames_sent_total: every finished write to a client is counted (the observation's work counter of
// oe-stream)
TEST(ws_frames_sent_counted)
{
    Edge edge;
    const std::uint64_t before = edge.server->counters().framesSent.load();
    WsClient c;
    CHECK(c.connect(edge.port(), { { "Authorization", "Bearer dev:701" } }));
    for (int i = 0; i < 3; ++i)
    {
        c.send(R"({"op":"ping"})");
        CHECK(c.until("pong").has_value());
    }
    c.send(R"({"op":"subscribe","channels":["orders"]})");
    CHECK(c.until("snapshot").has_value());
    const std::uint64_t received = c.frames.size();
    // the client can read a frame before the server's write completes and counts it
    std::uint64_t sent = 0;
    for (int i = 0; i < 1000 && (sent = edge.server->counters().framesSent.load() - before) < received; ++i)
    {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    CHECK_MSG(received >= 5 && sent >= received,
        "frames sent not counted: " + std::to_string(sent) + " counted, " + std::to_string(received) + " received");
}

namespace {

constexpr const char *ANON_SUBSCRIBE = R"({"op":"subscribe","channels":["engine"]})";

// the next frame as an object (nullopt when closed or timed out)
std::optional<json::object> nextObject(WsClient &c)
{
    auto f = c.next();
    if (!f)
    {
        return std::nullopt;
    }
    return json::parse(*f).as_object();
}

bool waitFor(const std::function<bool()> &done, int ms)
{
    const auto end = std::chrono::steady_clock::now() + std::chrono::milliseconds(ms);
    while (std::chrono::steady_clock::now() < end)
    {
        if (done())
        {
            return true;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    return done();
}

}

// A connection with no credential whose first frame subscribes to `engine` opens anonymously: `subscribed` [engine],
// then the newest engine frame, then every later engine and election frame; no frame of any user. Every other op that
// would reach user data is an error VALIDATION (counted as an anonymous refusal, never as an auth failure).
TEST(ws_anonymous_engine_subscription)
{
    Edge edge;
    edge.engine(R"({"type":"engine","v":1})");
    const std::uint64_t authFailedBefore = edge.server->counters().authFailed.load();
    WsClient a;
    CHECK(a.connect(edge.port()));
    a.send(ANON_SUBSCRIBE);
    auto f = nextObject(a);
    CHECK_MSG(f && "subscribed" == f->at("type").as_string() && 1 == f->at("channels").as_array().size() &&
            "engine" == f->at("channels").as_array()[0].as_string(),
        "the anonymous first frame is answered subscribed [engine]");
    f = nextObject(a);
    CHECK_MSG(f && "engine" == f->at("type").as_string() && 1 == f->at("v").as_int64(), "the newest engine frame follows");
    CHECK(waitFor([&] { return 1 == edge.server->counters().anonConnections.load(); }));

    // a signed-in user's traffic never reaches it; engine and election frames do
    WsClient u;
    CHECK(u.connect(edge.port(), { { "Authorization", "Bearer dev:801" } }));
    u.send(R"({"op":"subscribe","channels":["orders","fills","engine"]})");
    auto us = u.until("subscribed");
    CHECK_MSG(us && 3 == us->at("channels").as_array().size(), "a signed-in connection may name engine too");
    CHECK(u.until("snapshot").has_value());
    edge.withCore([](FakeCore &core) { core.create(801); });
    CHECK(u.until("order").has_value());
    edge.engine(R"({"type":"election","phase":"start"})", true);
    edge.engine(R"({"type":"engine","v":2})");
    f = nextObject(a);
    CHECK_MSG(f && "election" == f->at("type").as_string(), "an election frame reaches the anonymous connection");
    f = nextObject(a);
    CHECK_MSG(f && "engine" == f->at("type").as_string() && 2 == f->at("v").as_int64(), "a new engine frame follows");
    CHECK(u.until("election").has_value());

    // refusals: user channels, resume, auth
    for (const char *op : { R"({"op":"subscribe","channels":["orders"]})", R"({"op":"subscribe","channels":["fills"]})",
             R"({"op":"subscribe","channels":["balances","engine"]})",
             R"({"op":"subscribe","channels":["engine"],"resume":{"eventSeq":0}})", R"({"op":"auth","token":"dev:802"})" })
    {
        a.send(op);
        f = nextObject(a);
        CHECK_MSG(f && "error" == f->at("type").as_string() && "VALIDATION" == f->at("code").as_string(),
            std::string("refused with error VALIDATION: ") + op);
    }
    CHECK_MSG(5 == edge.server->counters().anonRefusedOps.load(),
        "anonymous refusals counted: " + std::to_string(edge.server->counters().anonRefusedOps.load()));
    // ping and unsubscribe are taken; nothing of a user arrived in between
    a.send(R"({"op":"ping"})");
    f = nextObject(a);
    CHECK_MSG(f && "pong" == f->at("type").as_string() && f->at("eventSeq").is_null(), "ping answered, no eventSeq");
    a.send(R"({"op":"unsubscribe","channels":["engine"]})");
    f = nextObject(a);
    CHECK_MSG(f && "subscribed" == f->at("type").as_string() && f->at("channels").as_array().empty(),
        "unsubscribe answered subscribed []");
    edge.engine(R"({"type":"engine","v":3})");
    a.send(R"({"op":"ping"})");
    f = nextObject(a);
    CHECK_MSG(f && "pong" == f->at("type").as_string(), "no engine frame after unsubscribe");
    CHECK_MSG(edge.server->counters().authFailed.load() == authFailedBefore, "an anonymous connection counted as an "
        "auth failure");
    // a userId key still closes 4003
    a.send(R"({"op":"ping","userId":801})");
    while (a.next().has_value())
    {
    }
    CHECK_MSG(4003 == a.closeCode, "a userId on an anonymous connection closes 4003, got " + std::to_string(a.closeCode));
    CHECK(waitFor([&] { return 0 == edge.server->counters().anonConnections.load(); }));
}

// The anonymous cap: above STREAM_ANON_MAX_CONNECTIONS the first frame is closed 1013 and counted (capacity), not as
// an auth failure; a closed anonymous connection frees its slot; a signed-in connection is not held to the cap.
TEST(ws_anonymous_cap)
{
    Edge edge(2);
    std::vector<std::unique_ptr<WsClient>> held;
    for (int i = 0; i < 2; ++i)
    {
        held.push_back(std::make_unique<WsClient>());
        CHECK(held.back()->connect(edge.port()));
        held.back()->send(ANON_SUBSCRIBE);
        CHECK(held.back()->until("subscribed").has_value());
    }
    CHECK(2 == edge.server->counters().anonConnections.load());
    {
        WsClient over;
        CHECK(over.connect(edge.port()));
        over.send(ANON_SUBSCRIBE);
        while (over.next().has_value())
        {
        }
        CHECK_MSG(1013 == over.closeCode, "above the anonymous cap: 1013, got " + std::to_string(over.closeCode));
    }
    CHECK(1 == edge.server->counters().anonRefusedCapacity.load());
    CHECK(0 == edge.server->counters().authFailed.load());
    {
        WsClient signedIn;
        CHECK(signedIn.connect(edge.port(), { { "Authorization", "Bearer dev:811" } }));
        signedIn.send(R"({"op":"ping"})");
        CHECK_MSG(signedIn.until("pong").has_value(), "a signed-in connection is not held to the anonymous cap");
    }
    held[0]->ws.close(websocket::close_code::normal);
    held.erase(held.begin());
    CHECK_MSG(waitFor([&] { return 1 == edge.server->counters().anonConnections.load(); }),
        "a closed anonymous connection frees its slot: " + std::to_string(edge.server->counters().anonConnections.load()));
    WsClient again;
    CHECK(again.connect(edge.port()));
    again.send(ANON_SUBSCRIBE);
    CHECK_MSG(again.until("subscribed").has_value(), "a freed slot is taken again");
}

// Without a credential every other first frame still closes 1008 and counts as an auth failure (a subscribe to a user
// channel, engine with a resume, an extra key).
TEST(ws_first_frame_other_than_engine_still_1008)
{
    Edge edge;
    int n = 0;
    for (const char *first : { R"({"op":"subscribe","channels":["orders"]})",
             R"({"op":"subscribe","channels":["engine","orders"]})",
             R"({"op":"subscribe","channels":["engine"],"resume":{"eventSeq":1}})", R"({"op":"ping"})" })
    {
        WsClient c;
        CHECK(c.connect(edge.port()));
        c.send(first);
        while (c.next().has_value())
        {
        }
        n++;
        CHECK_MSG(1008 == c.closeCode, std::string("first frame closes 1008: ") + first + ", got " +
            std::to_string(c.closeCode));
    }
    CHECK(waitFor([&] { return static_cast<std::uint64_t>(n) == edge.server->counters().authFailed.load(); }));
    CHECK(0 == edge.server->counters().anonConnections.load() && 0 == edge.server->counters().anonRefusedOps.load());
}

// An anonymous connection's ring ops are bounded: subscribe and unsubscribe above the burst are refused RATE_LIMITED
// (an anonymous refusal); its pings never reach the command ring and are always answered.
TEST(ws_anonymous_op_rate)
{
    Edge edge;
    WsClient a;
    CHECK(a.connect(edge.port()));
    a.send(ANON_SUBSCRIBE);
    CHECK(a.until("subscribed").has_value());
    int taken = 0;
    int limited = 0;
    for (int i = 0; i < 8; ++i)
    {
        a.send(0 == i % 2 ? R"({"op":"unsubscribe","channels":["engine"]})" : ANON_SUBSCRIBE);
    }
    for (int i = 0; i < 8; ++i)
    {
        auto f = nextObject(a);
        if (!f)
        {
            break;
        }
        const std::string type(f->at("type").as_string());
        taken += "subscribed" == type ? 1 : 0;
        limited += "error" == type && "RATE_LIMITED" == f->at("code").as_string() ? 1 : 0;
    }
    CHECK_MSG(taken >= 4 && taken <= 5 && 8 == taken + limited, "ops above the burst are refused: " +
        std::to_string(taken) + " taken, " + std::to_string(limited) + " refused");
    CHECK(static_cast<std::uint64_t>(limited) == edge.server->counters().anonRefusedOps.load());
    const std::uint64_t refusedBefore = edge.server->counters().opsRefused.load();
    for (int i = 0; i < 20; ++i)
    {
        a.send(R"({"op":"ping"})");
    }
    int pongs = 0;
    for (int i = 0; i < 20; ++i)
    {
        auto f = nextObject(a);
        pongs += f && "pong" == f->at("type").as_string() && f->at("eventSeq").is_null() ? 1 : 0;
    }
    CHECK_MSG(20 == pongs, "every ping of an anonymous connection is answered: " + std::to_string(pongs));
    CHECK(refusedBefore == edge.server->counters().opsRefused.load());
}

// A signed-in connection's ops are bounded before the command ring: one that repeats unsubscribe and resume gets the
// burst and then `error` RATE_LIMITED, and stays open. A client that subscribes once and pings is never refused.
TEST(ws_user_op_rate)
{
    Edge edge;
    WsClient steady;
    CHECK(steady.connect(edge.port(), { { "Authorization", "Bearer dev:701" } }));
    WsClient c;
    CHECK(c.connect(edge.port(), { { "Authorization", "Bearer dev:702" } }));
    edge.withCore([](FakeCore &core) { core.create(701); });
    const auto resumes = [&] {
        const st::StreamStats &s = edge.core.stats();
        std::uint64_t n = s.windowResumes.load();
        for (const auto &r : s.resyncs)
        {
            n += r.load();
        }
        return n;
    };
    for (int i = 0; i < 1000; ++i)
    {
        c.send(R"({"op":"subscribe","channels":["orders"],"resume":{"eventSeq":0}})");
        c.send(R"({"op":"unsubscribe","channels":["orders"]})");
    }
    std::uint64_t before = 0;
    for (int i = 0; i < 40 && (resumes() != before || 0 == before); ++i)
    {
        before = resumes();
        std::this_thread::sleep_for(std::chrono::milliseconds(250));
    }
    CHECK_MSG(resumes() >= 10 && resumes() <= 64, "1000 resumes on one connection: " + std::to_string(resumes()) + " served");
    const auto limited = c.until("error", 3000);
    CHECK_MSG(limited && "RATE_LIMITED" == limited->at("code").as_string(), "an op above the rate is answered RATE_LIMITED");
    CHECK(edge.server->counters().userOpsLimited.load() > 1000);

    // another connection is untouched: the browser client's subscribe and 40 pings (20 minutes of them) at once
    steady.send(R"({"op":"subscribe","channels":["orders"]})");
    CHECK(steady.until("snapshot").has_value());
    for (int i = 0; i < 40; ++i)
    {
        steady.send(R"({"op":"ping"})");
        CHECK(steady.until("pong").has_value());
    }
}

// The resumes of one user are bounded over all its connections, so reconnecting does not renew the budget; above it the
// connection closes 1013 and the client comes back after its delay. All the connections a user may hold can reconnect
// and resume at once, three times over, and another user is untouched.
TEST(ws_user_resume_rate)
{
    Edge edge;
    const char *RESUME = R"({"op":"subscribe","channels":["orders"],"resume":{"eventSeq":0}})";
    const auto resumeOnce = [&](const char *user, std::uint16_t &closeCode) {
        WsClient c;
        CHECK(c.connect(edge.port(), { { "Authorization", std::string("Bearer dev:") + user } }));
        c.send(RESUME);
        const bool taken = c.until("subscribed").has_value();
        closeCode = c.closeCode;
        if (taken)
        {
            c.ws.close(websocket::close_code::normal);
        }
        CHECK(waitFor([&] { return 0 == edge.server->counters().connections.load(); }));
        return taken;
    };
    int taken = 0;
    std::uint16_t code = 0;
    for (int i = 0; i < 24; ++i)
    {
        taken += resumeOnce("711", code) ? 1 : 0;
    }
    CHECK_MSG(24 == taken, "8 connections resuming three times over: " + std::to_string(taken));
    bool refused = false;
    for (int i = 0; i < 100 && !refused; ++i)
    {
        refused = !resumeOnce("711", code);
    }
    CHECK_MSG(refused && 1013 == code, "100 more resumes over new connections were all served, close code " +
        std::to_string(code));
    CHECK(1 == edge.server->counters().userResumesLimited.load());
    CHECK_MSG(resumeOnce("712", code), "one user's resumes refused another user");
}

// A close the server starts while it handles a client frame (4003 a userId, 1013 the anonymous cap, 1008 a bad first
// frame) releases the connection, and an anonymous slot, once the close handshake is done: well before
// STREAM_WS_IDLE_MS (5000 here), while the peer keeps its socket open.
TEST(ws_server_close_frees_the_slot)
{
    Edge edge(1);
    const auto held = [&] { return edge.server->counters().connections.load(); };
    const auto quickly = [&](const std::function<bool()> &done) { return waitFor(done, 1500); };
    // 4003 on an anonymous connection
    WsClient a;
    CHECK(a.connect(edge.port()));
    a.send(ANON_SUBSCRIBE);
    CHECK(a.until("subscribed").has_value());
    CHECK(1 == edge.server->counters().anonConnections.load());
    a.send(R"({"op":"ping","userId":5})");
    while (a.next().has_value())
    {
    }
    CHECK(4003 == a.closeCode);
    CHECK_MSG(quickly([&] { return 0 == edge.server->counters().anonConnections.load() && 0 == held(); }),
        "a server close held its connection (4003): " + std::to_string(held()) + " held, " +
            std::to_string(edge.server->counters().anonConnections.load()) + " anonymous");
    // 1013 above the anonymous cap (1 here)
    WsClient first;
    CHECK(first.connect(edge.port()));
    first.send(ANON_SUBSCRIBE);
    CHECK(first.until("subscribed").has_value());
    WsClient over;
    CHECK(over.connect(edge.port()));
    over.send(ANON_SUBSCRIBE);
    while (over.next().has_value())
    {
    }
    CHECK(1013 == over.closeCode);
    CHECK_MSG(quickly([&] { return 1 == held(); }), "a server close held its connection (1013): " +
        std::to_string(held()) + " held");
    // 1008 a bad first frame
    WsClient bad;
    CHECK(bad.connect(edge.port()));
    bad.send(R"({"op":"ping"})");
    while (bad.next().has_value())
    {
    }
    CHECK(1008 == bad.closeCode);
    CHECK_MSG(quickly([&] { return 1 == held(); }), "a server close held its connection (1008): " +
        std::to_string(held()) + " held");
}

// The listener's accepted socket sends a small frame at once, also while the client has not acknowledged the one before.
TEST(ws_accepted_socket_no_delay)
{
    Edge edge;
    WsClient c;
    CHECK(c.connect(edge.port()));
    const std::optional<bool> noDelay = gwtest::acceptedNoDelay(c.ws.next_layer().native_handle());
    CHECK_MSG(noDelay.has_value(), "the accepted socket was not found");
    CHECK_MSG(noDelay.value_or(false), "an accepted stream socket waits for the client's ACK");
}
