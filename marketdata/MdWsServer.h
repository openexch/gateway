#ifndef GATEWAY_MARKETDATA_MD_WS_SERVER_H
#define GATEWAY_MARKETDATA_MD_WS_SERVER_H

#include <array>
#include <atomic>
#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "gateway/common/DutyBridge.h"
#include "gateway/common/RateLimit.h"

#include "BookCore.h"

// MdWsServer - oe-marketdata's public listener: a WebSocket on Boost.Beast over one Asio reactor run by MD_IO_THREADS
// threads (md-io-<n>). Public market data: no credential is asked for or read on this socket (the user streams keep
// theirs in oe-stream). The I/O threads accept, parse client frames and write; they never touch a book or a
// subscription (the duty thread's BookCore), and the duty thread never touches a socket.
//
// Path /ws, and GET /api/candles (CandleRoute, with its CORS preflight), nothing else (404). Client frames, JSON: {"action":"subscribe","marketId":N}, {"action":"refresh",
// "marketId":N}, {"action":"ping"}, each with exactly these keys. Anything else (an extra or missing key, a key named twice)
// becomes an ERROR frame (BAD_REQUEST) sent in order by the duty thread.
// A frame above MD_WS_MAX_FRAME closes 1009. Every accepted action goes to the duty thread through the bounded command
// ring (MD_COMMAND_RING); a full ring drops the action and counts it (the open itself is closed 1013).
//
// Duty -> I/O: per connection an Outlet with a byte-bounded queue (MD_WS_QUEUE_BYTES). One write at a time on the
// connection's strand. When a frame would pass the bound the queue is dropped, nothing more is queued, and once the
// write in progress finishes the connection asks the duty thread for a resync: a fresh initial state. A connection
// whose write has not finished within MD_WS_UNWRITABLE_CLOSE_MS loses its socket. A connection that sent nothing (no
// frame, no pong to the server's pings) for MD_WS_IDLE_MS is closed. Admission: at accept, before any header, only
// instance-wide bounds apply: every accepted socket is inside MD_WS_MAX_CONNECTIONS, and at most MD_MAX_PENDING_HEADERS
// of them (all sources together) have not delivered their request head, each within MD_WS_IDLE_MS; above either the
// socket is closed at accept. Once the head is read, the client source (below) holds at most MD_SOURCE_MAX_CONNECTIONS
// connections, of which at most MD_SOURCE_MAX_PENDING are requests still being answered (a REST request, or a WebSocket
// upgrade whose handshake has not finished); above either the request is answered 429 RATE_LIMITED. IPv6 sources share
// these quotas by MD_SOURCE_IPV6_PREFIX.
//
// Quotas and budgets per source address (RateLimit.h, the gateway's rules): the source is the socket peer, or, when the
// peer is one of MD_TRUSTED_PROXIES, the right-most untrusted address of MD_CLIENT_IP_HEADER; an IPv6 source is cut to
// MD_SOURCE_IPV6_PREFIX bits. Every HTTP request on the port (the /ws upgrade, /api/candles, anything else) takes one
// token of MD_RATE_CONNECT; an empty bucket is 429 RATE_LIMITED with Retry-After and the connection closes. Every client
// frame takes one token of MD_RATE_MESSAGE; a refused frame is not acted on, and the first refusal of a run sends one
// ERROR RATE_LIMITED (the next accepted frame ends the run).
//
// clients_served (Readiness.h): false when a source input that had a subscriber (`inputMarkNs`, set by the duty thread)
// was not followed by any finished write within MD_SEND_STALL_MS, or when a queued frame waited that long.

namespace openexchange { namespace gateway { namespace marketdata {

struct MdCommand
{
    enum class Kind : std::uint8_t
    {
        NONE,
        OPEN,
        SUBSCRIBE,
        REFRESH,
        PING,
        BAD,
        RESYNC,
        GONE,
        LIMITED, // a client frame refused by MD_RATE_MESSAGE (the first of a run)
    };
    Kind kind = Kind::NONE;
    std::uint64_t connId = 0;
    std::shared_ptr<Outlet> outlet;
    std::int64_t marketId = 0;
    std::string text; // BAD: what was wrong
};

using MdCommandRing = MpmcRing<MdCommand>;

// A client frame -> its command, or a BAD command naming what was wrong (runs on an I/O thread). Each action takes an
// exact key set: {"action":"ping"}, {"action":"subscribe"|"refresh","marketId":<integer>}. A key outside the set, a
// missing key, a key named twice or anything but one JSON object refuses the frame.
MdCommand parseClientFrame(std::uint64_t connId, const std::string &text);

struct MdWsSettings
{
    std::string host;
    std::uint16_t port = 0;
    int ioThreads = 2;
    std::int64_t maxConnections = 4096;
    std::int64_t maxPendingHeaders = 256; // sockets of every source that have not delivered their request head
    std::int64_t sourceMaxConnections = 64; // per client source, counted from the request head on
    std::int64_t sourceMaxPendingConnections = 8;
    std::int64_t queueBytes = 524'288;
    std::int64_t unwritableCloseMs = 30'000;
    std::int64_t idleMs = 60'000;
    std::int64_t maxFrame = 65'536;
    std::int64_t sendStallMs = 5000;
    std::size_t maxHeaderBytes = 8192;
    Rate connectRate{ 10, 1000, "10/s" };
    std::int64_t connectBurst = 20;
    Rate messageRate{ 50, 1000, "50/s" };
    std::int64_t messageBurst = 100;
    std::vector<std::string> trustedProxies;
    std::string clientIpHeader = "X-Forwarded-For";
    int sourceV6PrefixBits = 64;
};

struct MdWsCounters
{
    std::atomic<std::int64_t> connections{ 0 };         // accepted sockets held, including incomplete HTTP requests
    std::atomic<std::uint64_t> refused{ 0 };            // closed at accept above MD_WS_MAX_CONNECTIONS
    std::atomic<std::int64_t> pendingHeaders{ 0 };      // accepted sockets whose request head has not arrived
    std::atomic<std::uint64_t> headersRefused{ 0 };     // closed at accept above MD_MAX_PENDING_HEADERS
    std::atomic<std::uint64_t> sourceRefusedConnections{ 0 }; // above one client source's connection cap
    std::atomic<std::uint64_t> sourceRefusedPending{ 0 }; // above one client source's cap of requests being answered
    std::atomic<std::uint64_t> notFound{ 0 };           // an HTTP request that is not the /ws upgrade
    std::atomic<std::uint64_t> opsRefused{ 0 };         // client actions dropped because the command ring was full
    std::atomic<std::uint64_t> closedSlow{ 0 };         // md_ws_closed_slow_total
    std::atomic<std::uint64_t> queueDrops{ 0 };         // queues dropped at MD_WS_QUEUE_BYTES
    std::atomic<std::int64_t> queueHighWater{ 0 };      // the most bytes one connection held queued
    std::atomic<std::uint64_t> limitedConnects{ 0 };    // HTTP requests refused 429 by MD_RATE_CONNECT
    std::atomic<std::uint64_t> limitedMessages{ 0 };    // client frames refused by MD_RATE_MESSAGE
    std::array<std::atomic<std::uint64_t>, static_cast<std::size_t>(FrameType::COUNT)> sent{}; // md_ws_frames_sent_total
    std::atomic<std::int64_t> pending{ 0 };             // frames queued and not yet written or dropped
    std::atomic<std::int64_t> waitingSinceNs{ -1 };     // the last write progress, or when pending left 0
};

class CandleRoute;

class MdWsServer
{
public:
    // `candles` null: /api/candles is 404 like any other path. `inputMarkNs` (BookCore's MdStats::inputMarkNs): the
    // oldest source input with a subscriber that no finished write has followed yet (-1 none); null: not judged.
    MdWsServer(MdWsSettings settings, MdCommandRing &commands, CandleRoute *candles = nullptr,
        std::atomic<std::int64_t> *inputMarkNs = nullptr);
    ~MdWsServer();
    MdWsServer(const MdWsServer &) = delete;
    MdWsServer &operator=(const MdWsServer &) = delete;

    bool bind(std::string &error);
    std::uint16_t boundPort() const noexcept;
    void start();
    bool stop(std::int64_t boundMs);
    bool accepting() const noexcept { return m_accepting.load(std::memory_order_acquire); }
    const MdWsCounters &counters() const noexcept;
    TrustedProxyUse proxyUse() const noexcept;
    // clients_served: no frame has waited for a connected client longer than MD_SEND_STALL_MS, and no source input with
    // a subscriber went that long without a finished write after it.
    bool clientsServed(std::int64_t nowNs) const noexcept;
    // GET /ready/edge (Admin.h edgeRoute): answered over HTTP before the connect budget (a load balancer's prober is
    // no client), status and JSON body from `edge` (method, target). Set once before start(); unset, a 404.
    using EdgeAnswer = std::function<std::pair<unsigned, std::string>(std::string_view method, std::string_view target)>;
    void setEdge(EdgeAnswer edge);

    struct Impl;

private:
    std::unique_ptr<Impl> m_impl;
    std::atomic<bool> m_accepting{ false };
};

}}}

#endif
