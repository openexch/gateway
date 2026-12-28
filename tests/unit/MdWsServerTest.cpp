// oe-marketdata's public listener, T1 in process: the real MdWsServer on a loopback port with a small duty loop in place
// of BookCore. A slow client (a bounded queue, a fresh state after it drains, closed after the unwritable time), a
// client that sends nothing (closed after the idle time), the other clients unaffected; clients_served against a sender
// that drops its frames (the MD_TC_SEND_DROPS test build); the per-source budgets of the public port.

#include <sys/socket.h>
#include <sys/time.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstring>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <vector>

#include <boost/asio/connect.hpp>
#include <boost/asio/ip/tcp.hpp>
#include <boost/beast/core.hpp>
#include <boost/beast/http.hpp>
#include <boost/beast/websocket.hpp>

#include "Check.h"

#include "CandleRoute.h"
#include "AcceptedSocket.h"
#include "MdWsServer.h"

using namespace openexchange::gateway;
using namespace openexchange::gateway::marketdata;
namespace beast = boost::beast;
namespace http = boost::beast::http;
namespace websocket = boost::beast::websocket;
namespace net = boost::asio;
using tcp = net::ip::tcp;

namespace {

std::int64_t monoNs()
{
    return std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now().time_since_epoch())
        .count();
}

Frame textFrame(std::string text, FrameType type = FrameType::BOOK_DELTA)
{
    return Frame{ std::make_shared<const std::string>(std::move(text)), type };
}

// The listener and a duty loop that keeps the outlets: OPEN and GONE are recorded, a RESYNC is answered with one
// "STATE" frame, a LIMITED with one "LIMITED" frame, a PING with a PONG; every accepted client action is counted.
class Front
{
public:
    explicit Front(MdWsSettings s, CandleRoute *candles = nullptr) : ring(4096), server(s, ring, candles, &inputMarkNs)
    {
        std::string error;
        if (!server.bind(error))
        {
            throw std::runtime_error(error);
        }
        server.start();
        duty = std::thread([this] { run(); });
    }
    ~Front()
    {
        stop = true;
        duty.join();
        server.stop(2000);
    }

    std::uint16_t port() const { return server.boundPort(); }

    // The connection ids open now, in open order.
    std::vector<std::uint64_t> open()
    {
        std::lock_guard<std::mutex> lock(mutex);
        std::vector<std::uint64_t> out;
        for (const auto &kv : outlets)
        {
            out.push_back(kv.first);
        }
        return out;
    }
    bool offer(std::uint64_t id, const Frame &f)
    {
        std::lock_guard<std::mutex> lock(mutex);
        const auto it = outlets.find(id);
        return outlets.end() != it && it->second->offer(f);
    }
    bool waitFor(const std::function<bool()> &cond, int ms)
    {
        const auto end = std::chrono::steady_clock::now() + std::chrono::milliseconds(ms);
        while (std::chrono::steady_clock::now() < end)
        {
            if (cond())
            {
                return true;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        return cond();
    }

    MdCommandRing ring;
    std::atomic<std::int64_t> inputMarkNs{ -1 };
    MdWsServer server;
    std::atomic<int> resyncs{ 0 };
    std::atomic<int> gones{ 0 };
    std::atomic<int> limited{ 0 };
    std::atomic<int> actions{ 0 };
    std::mutex mutex;
    std::map<std::uint64_t, std::shared_ptr<Outlet>> outlets;

private:
    void run()
    {
        while (!stop)
        {
            MdCommand c;
            while (ring.tryPop(c))
            {
                std::lock_guard<std::mutex> lock(mutex);
                switch (c.kind)
                {
                    case MdCommand::Kind::OPEN: outlets[c.connId] = c.outlet; break;
                    case MdCommand::Kind::GONE:
                        outlets.erase(c.connId);
                        gones++;
                        break;
                    case MdCommand::Kind::RESYNC:
                        if (const auto it = outlets.find(c.connId); outlets.end() != it)
                        {
                            it->second->resyncBegins();
                            it->second->offer(textFrame("STATE", FrameType::BOOK_SNAPSHOT));
                        }
                        resyncs++;
                        break;
                    case MdCommand::Kind::LIMITED:
                        if (const auto it = outlets.find(c.connId); outlets.end() != it)
                        {
                            it->second->offer(textFrame("LIMITED", FrameType::ERROR));
                        }
                        limited++;
                        break;
                    case MdCommand::Kind::PING:
                        if (const auto it = outlets.find(c.connId); outlets.end() != it)
                        {
                            it->second->offer(textFrame("PONG", FrameType::PONG));
                        }
                        actions++;
                        break;
                    default: actions++; break;
                }
                c = MdCommand{};
            }
            std::this_thread::sleep_for(std::chrono::microseconds(200));
        }
    }

    std::atomic<bool> stop{ false };
    std::thread duty;
};

// A blocking client; `rcvbuf` > 0 shrinks its receive buffer (a slow reader fills the path sooner).
class Client
{
public:
    Client() : ws(ioc) {}

    // `timeoutS` 0: reads block until a frame or the socket's end (a reader thread that must keep answering pings).
    bool connect(std::uint16_t port, int rcvbuf = 0, const std::vector<std::pair<std::string, std::string>> &headers = {},
        int timeoutS = 2)
    {
        beast::error_code ec;
        ws.next_layer().open(tcp::v4(), ec);
        if (rcvbuf > 0)
        {
            ::setsockopt(ws.next_layer().native_handle(), SOL_SOCKET, SO_RCVBUF, &rcvbuf, sizeof(rcvbuf));
        }
        ws.next_layer().connect(tcp::endpoint(net::ip::make_address("127.0.0.1"), port), ec);
        if (ec)
        {
            return false;
        }
        if (timeoutS > 0)
        {
            timeval tv{ timeoutS, 0 };
            ::setsockopt(ws.next_layer().native_handle(), SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
        }
        ws.set_option(websocket::stream_base::decorator([headers](websocket::request_type &req) {
            for (const auto &[k, v] : headers)
            {
                req.set(k, v);
            }
        }));
        websocket::response_type res;
        ws.handshake(res, "127.0.0.1", "/ws", ec);
        status = res.result_int();
        retryAfter = res.count(http::field::retry_after) ? std::string(res[http::field::retry_after]) : "";
        return !ec;
    }
    std::optional<std::string> next()
    {
        beast::flat_buffer b;
        beast::error_code ec;
        ws.read(b, ec);
        if (ec)
        {
            return std::nullopt;
        }
        return beast::buffers_to_string(b.data());
    }
    void send(const std::string &text)
    {
        beast::error_code ec;
        ws.write(net::buffer(text), ec);
    }

    net::io_context ioc;
    websocket::stream<tcp::socket> ws;
    unsigned status = 0;
    std::string retryAfter;
};

// A TCP client that can stop midway through its HTTP header, before request-source attribution is available.
class PartialClient
{
public:
    bool connect(std::uint16_t port, std::string_view bytes = "GET /ws HTTP/1.1\r\n")
    {
        beast::error_code ec;
        socket.connect(tcp::endpoint(net::ip::make_address("127.0.0.1"), port), ec);
        if (ec)
        {
            return false;
        }
        socket.write_some(net::buffer(bytes.data(), bytes.size()), ec);
        return true; // admission refusal may race the partial write; the TCP connection itself still succeeded
    }

    bool peerClosed()
    {
        char byte = 0;
        return 0 == ::recv(socket.native_handle(), &byte, sizeof(byte), MSG_PEEK | MSG_DONTWAIT);
    }

    void close()
    {
        beast::error_code ignored;
        socket.close(ignored);
    }

private:
    net::io_context ioc;
    tcp::socket socket{ ioc };
};

// One plain HTTP request; the status (0 when nothing came back).
unsigned httpStatus(std::uint16_t port, const std::string &target, const std::string &forwardedFor = "")
{
    net::io_context ioc;
    beast::tcp_stream s(ioc);
    beast::error_code ec;
    s.connect(tcp::endpoint(net::ip::make_address("127.0.0.1"), port), ec);
    if (ec)
    {
        return 0;
    }
    http::request<http::empty_body> req(http::verb::get, target, 11);
    req.set(http::field::host, "127.0.0.1");
    if (!forwardedFor.empty())
    {
        req.set("X-Forwarded-For", forwardedFor);
    }
    s.expires_after(std::chrono::seconds(3));
    http::write(s, req, ec);
    beast::flat_buffer b;
    http::response<http::string_body> res;
    http::read(s, b, res, ec);
    return ec && ec != http::error::end_of_stream ? 0 : res.result_int();
}

MdWsSettings settings()
{
    MdWsSettings s;
    s.host = "127.0.0.1";
    s.port = 0;
    s.ioThreads = 2;
    s.connectRate = Rate{ 1000, 1000, "1000/s" };
    s.connectBurst = 1000;
    s.messageRate = Rate{ 1000, 1000, "1000/s" };
    s.messageBurst = 1000;
    return s;
}

}

// ---------------------------------------------------------------- slow and silent clients

// Admission before the request head: every accepted socket holds a slot of the global pool, and the sockets whose head
// has not arrived (all sources together) are bounded by MD_MAX_PENDING_HEADERS, since no client source is known before
// the head. Refused sockets allocate no session; closing an incomplete request gives both slots back.
TEST(md_ws_prehandshake_admission)
{
    {
        MdWsSettings s = settings();
        s.maxConnections = 2;
        s.maxPendingHeaders = 1; // below the pool; the pool is reached by a socket that delivered its head
        Front front(s);
        Client established;
        CHECK(established.connect(front.port()));
        PartialClient first;
        PartialClient over;
        CHECK(first.connect(front.port(), "G"));
        CHECK(front.waitFor([&] { return 2 == front.server.counters().connections.load(); }, 3000));
        CHECK(over.connect(front.port()));
        CHECK(front.waitFor([&] { return over.peerClosed(); }, 3000));
        CHECK(1 == front.server.counters().refused.load() && 2 == front.server.counters().connections.load());
        first.close();
        CHECK(front.waitFor([&] { return 1 == front.server.counters().connections.load(); }, 3000));
        Client legitimate;
        CHECK_MSG(legitimate.connect(front.port()), "a released pre-handshake slot was not reusable by a WebSocket");
    }
    {
        MdWsSettings s = settings();
        s.maxConnections = 8;
        s.maxPendingHeaders = 1;
        Front front(s);
        const MdWsCounters &c = front.server.counters();
        PartialClient first;
        PartialClient overPending;
        CHECK(first.connect(front.port()));
        CHECK(front.waitFor([&] { return 1 == c.pendingHeaders.load(); }, 3000));
        CHECK(overPending.connect(front.port()));
        CHECK(front.waitFor([&] { return overPending.peerClosed(); }, 3000));
        CHECK(1 == c.headersRefused.load() && 1 == c.connections.load());
        first.close();
        CHECK(front.waitFor([&] { return 0 == c.connections.load() && 0 == c.pendingHeaders.load(); }, 3000));
        // a delivered head gives the slot back: several WebSockets are held with one slot
        Client established;
        Client another;
        CHECK(established.connect(front.port()));
        CHECK(another.connect(front.port()));
        PartialClient pending;
        CHECK(pending.connect(front.port()));
        CHECK(front.waitFor([&] { return 1 == c.pendingHeaders.load() && 3 == c.connections.load(); }, 3000));
        PartialClient overAgain;
        CHECK(overAgain.connect(front.port()));
        CHECK(front.waitFor([&] { return overAgain.peerClosed(); }, 3000));
        CHECK(2 == c.headersRefused.load());
    }
    {
        MdWsSettings s = settings();
        s.maxConnections = 4;
        s.sourceMaxConnections = 2;
        s.sourceMaxPendingConnections = 1;
        Front front(s);
        Client first;
        Client second;
        CHECK(first.connect(front.port()));
        CHECK(second.connect(front.port()));
        Client overSource;
        CHECK_MSG(!overSource.connect(front.port()) && 429 == overSource.status,
            "a source past MD_SOURCE_MAX_CONNECTIONS was not refused 429");
        CHECK(1 == front.server.counters().sourceRefusedConnections.load());
        CHECK(front.waitFor([&] { return 2 == front.server.counters().connections.load(); }, 3000));
        beast::error_code ignored;
        first.ws.next_layer().close(ignored);
        CHECK(front.waitFor([&] { return 1 == front.server.counters().connections.load(); }, 3000));
        Client reconnect;
        CHECK_MSG(reconnect.connect(front.port()), "a released source slot was not reusable by a WebSocket");
    }
}

// Behind a trusted proxy the source quotas belong to the client the proxy names: one client at its connection cap, or
// with its MD_SOURCE_MAX_PENDING requests still being answered (candle reads the market history has not answered yet),
// does not refuse another client behind the same proxy.
TEST(md_ws_source_quota_follows_the_forwarded_client)
{
    using Headers = std::vector<std::pair<std::string, std::string>>;
    const Headers a = { { "X-Forwarded-For", "198.51.100.1" } };
    const Headers b = { { "X-Forwarded-For", "198.51.100.2" } };
    {
        MdWsSettings s = settings();
        s.trustedProxies = { "127.0.0.1" };
        s.sourceMaxConnections = 2;
        s.sourceMaxPendingConnections = 1;
        Front front(s);
        Client a1;
        Client a2;
        CHECK(a1.connect(front.port(), 0, a));
        CHECK(a2.connect(front.port(), 0, a));
        Client aOver;
        CHECK_MSG(!aOver.connect(front.port(), 0, a) && 429 == aOver.status,
            "a third connection of one client was not refused 429");
        CHECK(1 == front.server.counters().sourceRefusedConnections.load());
        Client b1;
        Client b2;
        CHECK_MSG(b1.connect(front.port(), 0, b) && b2.connect(front.port(), 0, b),
            "one client at its connection cap refused another client behind the same proxy");
    }
    {
        std::atomic<bool> answer{ false };
        std::atomic<int> reads{ 0 };
        CandleRouteSettings rs;
        CandleRoute route(rs, [&](const CandleQuery &, std::vector<CandleRow> &, std::string &) {
            reads++;
            while (!answer.load())
            {
                std::this_thread::sleep_for(std::chrono::milliseconds(2));
            }
            return true;
        });
        route.start();
        {
            MdWsSettings s = settings();
            s.trustedProxies = { "127.0.0.1" };
            s.sourceMaxConnections = 8;
            s.sourceMaxPendingConnections = 2;
            Front front(s, &route);
            const MdWsCounters &c = front.server.counters();
            net::io_context ioc;
            const auto ask = [&](const std::string &forwardedFor) {
                auto stream = std::make_unique<beast::tcp_stream>(ioc);
                stream->connect(tcp::endpoint(net::ip::make_address("127.0.0.1"), front.port()));
                http::request<http::empty_body> req(http::verb::get, "/api/candles?marketId=1&interval=1m&limit=1", 11);
                req.set(http::field::host, "127.0.0.1");
                req.set("X-Forwarded-For", forwardedFor);
                http::write(*stream, req);
                return stream;
            };
            auto r1 = ask("198.51.100.1");
            auto r2 = ask("198.51.100.1");
            CHECK(front.waitFor([&] { return 1 == reads.load() && 2 == c.connections.load() &&
                0 == c.pendingHeaders.load(); }, 3000));
            std::this_thread::sleep_for(std::chrono::milliseconds(50));
            Client aOver;
            CHECK_MSG(!aOver.connect(front.port(), 0, a) && 429 == aOver.status,
                "a client with MD_SOURCE_MAX_PENDING requests being answered opened another");
            CHECK(1 == c.sourceRefusedPending.load());
            Client b1;
            CHECK_MSG(b1.connect(front.port(), 0, b),
                "one client at its pending cap refused another client behind the same proxy");
            answer = true;
            for (auto *r : { r1.get(), r2.get() })
            {
                beast::flat_buffer buffer;
                http::response<http::string_body> res;
                beast::error_code ec;
                r->expires_after(std::chrono::seconds(3));
                http::read(*r, buffer, res, ec);
                CHECK_MSG(!ec && 200 == res.result_int(), "a held candle read was not answered: " + ec.message());
            }
        }
        route.stop(2000);
    }
}

// A forwarding header is read only from a trusted proxy: from any other peer the quota stays the peer's, whatever
// address the client claims.
TEST(md_ws_source_quota_ignores_forwarding_from_an_untrusted_peer)
{
    for (const std::vector<std::string> &proxies : { std::vector<std::string>{}, std::vector<std::string>{ "10.0.0.0/8" } })
    {
        MdWsSettings s = settings();
        s.trustedProxies = proxies;
        s.sourceMaxConnections = 2;
        s.sourceMaxPendingConnections = 1;
        Front front(s);
        Client first;
        Client second;
        CHECK(first.connect(front.port(), 0, { { "X-Forwarded-For", "198.51.100.1" } }));
        // The client has its 101 before the server has seen that write complete, and until then the upgrade is pending
        // (a cap of 1 here). An open connection the duty thread knows is no longer pending.
        CHECK(front.waitFor([&] { return 1 == front.open().size(); }, 3000));
        CHECK(second.connect(front.port(), 0, { { "X-Forwarded-For", "198.51.100.2" } }));
        Client third;
        CHECK_MSG(!third.connect(front.port(), 0, { { "X-Forwarded-For", "198.51.100.3" } }) && 429 == third.status,
            "a client-supplied X-Forwarded-For from an untrusted peer bought a fresh source quota");
        CHECK(1 == front.server.counters().sourceRefusedConnections.load());
    }
}

TEST(md_ws_slow_client)
{
    MdWsSettings s = settings();
    s.queueBytes = 262'144;
    s.unwritableCloseMs = 2000;
    s.idleMs = 6000;
    Front front(s);
    Client normal;
    Client slow;
    CHECK(normal.connect(front.port(), 0, {}, 0));
    CHECK(slow.connect(front.port(), 4096));
    CHECK(front.waitFor([&] { return 2 == front.open().size(); }, 3000));
    const std::vector<std::uint64_t> ids = front.open();
    if (2 != ids.size())
    {
        return;
    }
    const std::uint64_t normalId = ids[0];
    const std::uint64_t slowId = ids[1];
    // the normal client reads everything; every frame offered to it must arrive, in order
    std::atomic<int> normalSeen{ 0 };
    std::atomic<bool> normalOrdered{ true };
    std::atomic<bool> reading{ true };
    std::thread reader([&] {
        int expect = 0;
        while (reading)
        {
            const auto f = normal.next();
            if (!f)
            {
                break;
            }
            if (0 == f->rfind("F", 0))
            {
                const int n = std::stoi(f->substr(1, f->find(' ') - 1));
                normalOrdered = normalOrdered && n == expect;
                expect = n + 1;
                normalSeen++;
            }
        }
    });
    // 32 KB frames, one per ms to each: the slow client's path fills, then its queue hits the bound
    const std::string pad(32 * 1024, 'x');
    int normalOffered = 0;
    bool normalRefused = false;
    const auto end = std::chrono::steady_clock::now() + std::chrono::seconds(10);
    for (int n = 0; std::chrono::steady_clock::now() < end; ++n)
    {
        if (front.offer(normalId, textFrame("F" + std::to_string(n) + " " + pad)))
        {
            normalOffered++;
        }
        else
        {
            normalRefused = true;
        }
        front.offer(slowId, textFrame("S" + std::to_string(n) + " " + pad));
        if (front.server.counters().queueDrops.load() > 0 || front.server.counters().queueHighWater.load() > s.queueBytes)
        {
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    auto finish = [&] {
        reading = false;
        beast::error_code ignored;
        normal.ws.next_layer().shutdown(tcp::socket::shutdown_both, ignored);
        reader.join();
    };
    const std::int64_t high = front.server.counters().queueHighWater.load();
    CHECK_MSG(high <= s.queueBytes, "client queue grew past its setting: " + std::to_string(high) + " bytes held, " +
        "MD_WS_QUEUE_BYTES " + std::to_string(s.queueBytes));
    if (high > s.queueBytes)
    {
        finish(); // the rest of the case stands on the bound
        return;
    }
    CHECK_MSG(1 == front.server.counters().queueDrops.load(), "the slow client's queue was never dropped at its bound");
    // the slow client reads again: it drains and gets a fresh state (the resync), and is not closed
    bool sawState = false;
    for (int i = 0; i < 100'000 && !sawState; ++i)
    {
        const auto f = slow.next();
        if (!f)
        {
            break;
        }
        sawState = "STATE" == *f;
    }
    CHECK_MSG(sawState && 1 == front.resyncs.load(), "no fresh state after the slow client drained (resyncs " +
        std::to_string(front.resyncs.load()) + ")");
    CHECK(0 == front.server.counters().closedSlow.load());
    // the other client was not touched by any of it
    CHECK(front.waitFor([&] { return normalSeen.load() == normalOffered; }, 5000));
    CHECK_MSG(!normalRefused && normalOrdered && normalSeen.load() == normalOffered,
        "another client was affected: " + std::to_string(normalSeen.load()) + " of " + std::to_string(normalOffered) +
            " frames");

    // a client that stops reading for good: closed after MD_WS_UNWRITABLE_CLOSE_MS
    Client stuck;
    CHECK(stuck.connect(front.port(), 4096));
    CHECK(front.waitFor([&] { return 3 == front.open().size(); }, 3000));
    const std::uint64_t stuckId = front.open().back();
    const int gonesBefore = front.gones.load();
    const auto t0 = std::chrono::steady_clock::now();
    for (int n = 0; front.gones.load() == gonesBefore && std::chrono::steady_clock::now() - t0 < std::chrono::seconds(10);
         ++n)
    {
        front.offer(stuckId, textFrame("S" + std::to_string(n) + " " + pad));
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    CHECK_MSG(1 == front.server.counters().closedSlow.load() && front.gones.load() == gonesBefore + 1,
        "a client that never drained was not closed after the unwritable time");
    CHECK(front.server.clientsServed(monoNs()));

    // a client that sends nothing (no frame, no pong): closed after MD_WS_IDLE_MS
    Client silent;
    silent.connect(front.port());
    CHECK(front.waitFor([&] { return 3 == front.open().size(); }, 3000));
    const int beforeIdle = front.gones.load();
    const auto t1 = std::chrono::steady_clock::now();
    CHECK(front.waitFor([&] { return front.gones.load() == beforeIdle + 1; }, 12'000));
    const auto idleMs = std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - t1);
    CHECK_MSG(idleMs.count() >= 3000, "the silent client was closed after " + std::to_string(idleMs.count()) + " ms");
    // the reading client answers the pings and stays
    CHECK(2 == front.open().size());
    finish();
}

// ---------------------------------------------------------------- clients_served

// The normal build: frames reach the client, clients_served holds and the sent counter moves. The MD_TC_SEND_DROPS
// build (a sender that drops every frame): clients_served clears after MD_SEND_STALL_MS and the counter stays flat.
TEST(md_ws_clients_served)
{
    MdWsSettings s = settings();
    s.sendStallMs = 300;
    Front front(s);
    Client c;
    CHECK(c.connect(front.port()));
    CHECK(front.waitFor([&] { return 1 == front.open().size(); }, 3000));
    if (front.open().empty())
    {
        return;
    }
    const std::uint64_t id = front.open()[0];
    auto sentTotal = [&] {
        std::uint64_t n = 0;
        for (const auto &v : front.server.counters().sent)
        {
            n += v.load();
        }
        return n;
    };
    const std::uint64_t before = sentTotal();
    std::thread reader([&] {
        while (c.next())
        {
        }
    });
    // the ladder updates: an input with a subscriber is marked, then its frame is offered, every 20 ms for 1 s
    bool servedThroughout = true;
    for (int i = 0; i < 50; ++i)
    {
        std::int64_t none = -1;
        front.inputMarkNs.compare_exchange_strong(none, monoNs());
        front.offer(id, textFrame("{\"type\":\"BOOK_DELTA\",\"n\":" + std::to_string(i) + "}"));
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
        servedThroughout = servedThroughout && front.server.clientsServed(monoNs());
    }
    const bool served = front.server.clientsServed(monoNs());
    const std::uint64_t sent = sentTotal() - before;
#ifdef MD_TC_SEND_DROPS
    CHECK_MSG(!served, "ready while no frame reaches a client");
    CHECK_MSG(0 == sent, "frames counted as sent by a sender that dropped them: " + std::to_string(sent));
#else
    CHECK_MSG(served && servedThroughout, "clients_served false while frames reach the client");
    CHECK_MSG(sent >= 50, "md_ws_frames_sent_total did not move: " + std::to_string(sent));
    // the input stops: nothing is owed, clients_served holds
    std::this_thread::sleep_for(std::chrono::milliseconds(500));
    CHECK(front.server.clientsServed(monoNs()));
#endif
    beast::error_code ignored;
    c.ws.next_layer().shutdown(tcp::socket::shutdown_both, ignored);
    reader.join();
}

// ---------------------------------------------------------------- the public port's budgets

TEST(md_ws_rate_limits)
{
    MdWsSettings s = settings();
    s.connectRate = Rate{ 1, 1000, "1/s" };
    s.connectBurst = 2;
    s.messageRate = Rate{ 1, 1000, "1/s" };
    s.messageBurst = 3;
    s.trustedProxies = { "127.0.0.1" };
    Front front(s);
    const std::vector<std::pair<std::string, std::string>> a = { { "X-Forwarded-For", "203.0.113.7" } };
    const std::vector<std::pair<std::string, std::string>> b = { { "X-Forwarded-For", "203.0.113.8" } };
    // the connection budget per source, read behind the trusted proxy: two for 203.0.113.7, then 429 with Retry-After
    Client c1;
    Client c2;
    Client c3;
    CHECK(c1.connect(front.port(), 0, a));
    CHECK(c2.connect(front.port(), 0, a));
    CHECK_MSG(!c3.connect(front.port(), 0, a) && 429 == c3.status && !c3.retryAfter.empty(),
        "a source past MD_RATE_CONNECT was not refused (status " + std::to_string(c3.status) + ")");
    // another source has its own budget; every HTTP request on the port takes from it, not only the upgrade
    Client c4;
    CHECK(c4.connect(front.port(), 0, b));
    CHECK(404 == httpStatus(front.port(), "/nothing", "203.0.113.8"));
    CHECK_MSG(429 == httpStatus(front.port(), "/api/candles", "203.0.113.8"), "a REST request outside the budget");
    CHECK(2 == front.server.counters().limitedConnects.load());
    // the message budget: three frames pass, the fourth and fifth are refused, with one ERROR RATE_LIMITED for the run
    CHECK(front.waitFor([&] { return 3 == front.open().size(); }, 3000));
    for (int i = 0; i < 5; ++i)
    {
        c1.send("{\"action\":\"ping\"}");
    }
    CHECK(front.waitFor([&] { return 3 == front.actions.load() && 1 == front.limited.load(); }, 3000));
    CHECK_MSG(3 == front.actions.load() && 1 == front.limited.load() && 2 == front.server.counters().limitedMessages.load(),
        "client frames past MD_RATE_MESSAGE were acted on (" + std::to_string(front.actions.load()) + " actions, " +
            std::to_string(front.limited.load()) + " refusal runs)");
    int pongs = 0;
    bool limitedFrame = false;
    for (int i = 0; i < 4; ++i)
    {
        const auto f = c1.next();
        pongs += f && "PONG" == *f ? 1 : 0;
        limitedFrame = limitedFrame || (f && "LIMITED" == *f);
    }
    CHECK(3 == pongs && limitedFrame);
    // the budget is per source: c2 (same source) is refused too; after a refill a frame passes and ends the run
    c2.send("{\"action\":\"ping\"}");
    CHECK(front.waitFor([&] { return 2 == front.limited.load(); }, 3000));
    std::this_thread::sleep_for(std::chrono::milliseconds(1100));
    c1.send("{\"action\":\"ping\"}");
    CHECK(front.waitFor([&] { return 4 == front.actions.load(); }, 3000));
    c1.send("{\"action\":\"ping\"}");
    c1.send("{\"action\":\"ping\"}");
    CHECK(front.waitFor([&] { return 3 == front.limited.load(); }, 3000));

    // without a trusted proxy the header is never read: every request is the socket peer's
    MdWsSettings direct = settings();
    direct.connectRate = Rate{ 1, 60'000, "1/min" };
    direct.connectBurst = 1;
    Front plain(direct);
    Client d1;
    Client d2;
    CHECK(d1.connect(plain.port(), 0, a));
    CHECK_MSG(!d2.connect(plain.port(), 0, b) && 429 == d2.status, "the client-IP header was read from an untrusted peer");
}

// Each client action takes its exact key set, each key once: {"action":"ping"}, {"action":"subscribe"|"refresh",
// "marketId":<integer>}. One extra key, a missing key or a key named twice makes the frame BAD (an ERROR frame), never
// an action.
TEST(md_ws_client_frames_exact)
{
    using K = MdCommand::Kind;
    struct Taken
    {
        const char *frame;
        K kind;
        std::int64_t marketId;
    };
    for (const Taken &t : { Taken{ R"({"action":"ping"})", K::PING, 0 },
             Taken{ R"({"action":"subscribe","marketId":7})", K::SUBSCRIBE, 7 },
             Taken{ R"({"marketId":7,"action":"subscribe"})", K::SUBSCRIBE, 7 },
             Taken{ R"({"action":"refresh","marketId":9})", K::REFRESH, 9 },
             Taken{ R"({"action":"refresh","marketId":9223372036854775807})", K::REFRESH, INT64_MAX } })
    {
        const MdCommand c = parseClientFrame(3, t.frame);
        CHECK_MSG(t.kind == c.kind && t.marketId == c.marketId && 3 == c.connId, std::string(t.frame) + " -> " + c.text);
    }
    struct Refused
    {
        const char *frame;
        const char *needle;
    };
    for (const Refused &r : { Refused{ R"({"action":"ping","marketId":7})", "unknown field marketId" },
             Refused{ R"({"action":"ping","x":1})", "unknown field x" },
             Refused{ R"({"action":"subscribe","marketId":7,"depth":10})", "unknown field depth" },
             Refused{ R"({"action":"refresh","marketId":7,"userId":1})", "unknown field userId" },
             Refused{ R"({"action":"subscribe","marketId":7,"Action":"ping"})", "unknown field Action" },
             Refused{ R"({"action":"subscribe"})", "needs marketId" },
             Refused{ R"({"action":"refresh"})", "needs marketId" },
             Refused{ R"({"marketId":7})", "action is required" },
             Refused{ R"({"action":"unsubscribe","marketId":7})", "unknown action" },
             Refused{ R"({"action":"ping","action":"ping"})", "action is given twice" },
             Refused{ R"({"action":"subscribe","marketId":7,"marketId":8})", "marketId is given twice" },
             Refused{ R"({"action":"ping","action":"subscribe","marketId":7})", "action is given twice" },
             Refused{ R"({"action":"subscribe","marketId":9223372036854775808})", "needs marketId" },
             Refused{ R"({"action":"refresh","marketId":18446744073709551616})", "needs marketId" },
             Refused{ R"({"action":"subscribe","marketId":7.0})", "needs marketId" },
             Refused{ R"(["ping"])", "JSON object" }, Refused{ "{", "JSON object" } })
    {
        const MdCommand c = parseClientFrame(3, r.frame);
        CHECK_MSG(K::BAD == c.kind && std::string::npos != c.text.find(r.needle), std::string(r.frame) + " -> " + c.text);
    }
}

// The listener's accepted socket sends a small frame at once, also while the client has not acknowledged the one
// before. The printed gap is the time between the arrivals of two frames offered together (a wait for the client's
// delayed ACK is about 40 ms on Linux).
TEST(md_ws_accepted_socket_no_delay)
{
    Front front(settings());
    Client c;
    CHECK(c.connect(front.port()));
    const std::optional<bool> noDelay = gwtest::acceptedNoDelay(c.ws.next_layer().native_handle());
    CHECK_MSG(noDelay.has_value(), "the accepted socket was not found");
    CHECK(front.waitFor([&] { return 1 == front.open().size(); }, 2000));
    const std::uint64_t id = front.open().at(0);
    std::vector<double> gaps;
    for (int i = 0; i < 60; ++i)
    {
        CHECK(front.offer(id, textFrame("{\"first\":1}")) && front.offer(id, textFrame("{\"second\":2}")));
        CHECK(c.next().has_value());
        const std::int64_t first = monoNs();
        CHECK(c.next().has_value());
        gaps.push_back(static_cast<double>(monoNs() - first) / 1e6);
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    std::sort(gaps.begin(), gaps.end());
    std::printf("two frames in a row: gap median %.3f ms, p90 %.3f ms, max %.3f ms (%zu pairs)\n", gaps[gaps.size() / 2],
        gaps[gaps.size() * 9 / 10], gaps.back(), gaps.size());
    CHECK_MSG(noDelay.value_or(false), "an accepted market data socket waits for the client's ACK");
}
