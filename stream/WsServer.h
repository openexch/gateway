#ifndef GATEWAY_STREAM_WS_SERVER_H
#define GATEWAY_STREAM_WS_SERVER_H

#include <array>
#include <atomic>
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <thread>

#include "gateway/common/Authenticator.h"
#include "gateway/common/DutyBridge.h"

#include "StreamCore.h"

// WsServer - oe-stream's WebSocket backend on Boost.Beast over one Asio reactor run by STREAM_IO_THREADS threads
// (st-io-<n>). It is plaintext and therefore binds loopback only, behind a same-host TLS terminator. The I/O threads
// accept, authenticate, parse client frames and write; they never touch the cluster session or any window or cache
// state (the duty thread's), and the duty thread never touches a socket.
//
// Path /ws/v2, nothing else; a query string is refused (400): a credential never comes from a URL. One credential, by
// one of three paths:
//   Sec-WebSocket-Protocol: bearer, <token>   (browsers; the answer names the "bearer" subprotocol)
//   Authorization: Bearer <token> | X-API-Key  (non-browser clients)
//   a first frame {"op":"auth","token":"..."} within STREAM_WS_AUTH_TIMEOUT_MS of the upgrade (a header-less client)
// Two credentials at once are 401; a header credential that fails is answered over HTTP (401, 429, 503) before any
// upgrade; a first-frame credential that fails closes 1008 (1013 when the users store cannot answer). The principal
// decides the user: a "userId" key anywhere in any client frame closes the connection 4003.
//
// The client source of a connection is read from its request head: the socket peer, or the right-most untrusted
// STREAM_CLIENT_IP_HEADER address when the peer is in STREAM_TRUSTED_PROXIES; IPv6 sources share
// STREAM_SOURCE_IPV6_PREFIX. The listener is loopback only, so in a deployment the peer is the same-host TLS terminator
// and the client source comes from the header it sets. A demo bearer token the cache does not hold takes one
// STREAM_TOKEN_LOOKUP_RATE + _BURST token for that source before the users store is asked. Header, subprotocol and
// first-frame credentials all use the same budget. JWT, API-key, dev and cached demo credentials do not spend it.
//
// Admission is bounded inside STREAM_MAX_CONNECTIONS. At accept, before any header, only instance-wide bounds apply:
// STREAM_MAX_CONNECTIONS, and STREAM_MAX_PENDING_HEADERS sockets (all sources together) that have not delivered their
// request head, each given STREAM_WS_AUTH_TIMEOUT_MS to deliver it; above either the socket is closed at accept. Once
// the head is read, the client source holds at most STREAM_SOURCE_MAX_CONNECTIONS connections, of which at most
// STREAM_SOURCE_MAX_PENDING have not yet authenticated or opened anonymously; above either the request is answered
// HTTP 429 RATE_LIMITED. One user holds at most STREAM_USER_MAX_CONNECTIONS authenticated sockets. Each actor cap is
// below the global cap, so one source or account cannot take the reconnect capacity left for other clients. A user
// refusal is HTTP 429 before upgrade or close 1013 after first-frame authentication.
//
// Anonymous (a signed-out viewer of the engine status): a connection with no header credential whose first frame is
// exactly {"op":"subscribe","channels":["engine"]} (no resume) opens with no user instead of closing 1008. It receives
// `subscribed`, the newest `engine` frame and every later one, and every `election` frame; nothing of any user and no
// core query. On it `ping`, `unsubscribe` and a subscribe of `engine` alone are taken; a subscribe naming orders, fills
// or balances, a resume and an `auth` op are answered `error` VALIDATION, and subscribe or unsubscribe ops above
// 1/s (burst 4) `error` RATE_LIMITED (both stream_ws_anon_refused_total{reason="op"}); its pings are answered on the
// I/O side (pong with eventSeq null) and never take a command ring slot;
// a userId key still closes 4003; the idle rule is the same. At most STREAM_ANON_MAX_CONNECTIONS such connections, a
// share of STREAM_MAX_CONNECTIONS: above it the first frame is answered with a close 1013
// (stream_ws_anon_refused_total{reason="capacity"}). Neither counts as an auth failure.
//
// Client frames: {"op":"subscribe","channels":[...],"resume":{"eventSeq":N}?}, {"op":"unsubscribe","channels":[...]},
// {"op":"ping"}; anything else (an unknown op, an unknown key, a bad channel) is an `error` frame, code VALIDATION. A
// frame above STREAM_WS_MAX_MESSAGE_BYTES closes 1009. Every accepted op goes to the duty thread through the bounded
// command ring (STREAM_COMMAND_RING); a full ring refuses the op (`error` OVERLOADED, or close 1013 for the open itself).
// Before the ring, a signed-in connection's ops take a token of the connection's rate (10/s, burst 50; above it `error`
// RATE_LIMITED, the connection stays open) and a subscribe with a resume one of its user's (2/s, burst 32 or four per
// allowed connection; above it close 1013 RATE_LIMITED, so the client reconnects after its delay instead of staying
// connected without the subscription). stream_ws_ops_limited_total{reason="op"|"resume"}.
//
// Duty -> I/O: per connection a WsOutlet, a small lock-free handover ring the duty thread fills from the connection's
// bounded queue (StreamCore) and the connection's strand drains in order, one write at a time. The duty thread wakes a
// connection through the st-wake thread (an atomic notify, no lock and no syscall that can block on the duty thread);
// st-wake posts the write to the strand.
//
// Authority and liveness: a JWT connection closes at exp. A demo connection's token is rechecked against the users store
// within every GATEWAY_TOKEN_CACHE_TTL_MS, at a spread time, while frames go on: one check per token for all its
// connections, and few checks with the store at once, so a new sign-in is not held up by them. When the store cannot
// answer that many, each token is checked less often, in turn. A token the store answers is revoked or rotated closes
// its connections at once (1008 AUTH_REVOKED). A store that is busy or away says nothing about the token:
// the check is repeated at spread times, and the connection closes (1013 AUTH_UNAVAILABLE) once the last confirmation is
// older than GATEWAY_TOKEN_STALE_MS (counted from when the store was asked, not from its answer), the bound the REST routes use. A ping is sent every STREAM_WS_PING_MS while the connection is not writing; a connection that sent
// nothing (no frame, no pong) for STREAM_WS_IDLE_MS is closed 1001. A close the duty thread asks for (4001 at the queue
// bound) is sent after the write in progress; a peer that does not let that write finish within STREAM_WS_IDLE_MS loses
// its socket.

namespace openexchange { namespace gateway { namespace stream {

struct StreamCommand
{
    enum class Kind : std::uint8_t
    {
        NONE,
        OPEN,
        SUBSCRIBE,
        UNSUBSCRIBE,
        PING,
        GONE,
    };
    Kind kind = Kind::NONE;
    std::uint64_t connId = 0;
    std::int64_t userId = 0;
    bool anonymous = false; // OPEN: a connection with no user (engine status only; StreamCore::openAnonymous)
    std::shared_ptr<Outlet> outlet;
    unsigned channels = 0;
    bool hasResume = false;
    std::int64_t resumeFrom = 0;
    std::int64_t frameUserId = 0; // read only by the test-only control GW_NC_ROUTE_BY_FRAME_USER
};

using CommandRing = MpmcRing<StreamCommand>;

struct WsServerSettings
{
    std::string host;
    std::uint16_t port = 0;
    int ioThreads = 2;
    std::int64_t maxConnections = 2000;
    Rate tokenLookupRate{ 60, 60'000, "60/min" };
    std::int64_t tokenLookupBurst = 20;
    std::vector<std::string> trustedProxies;
    std::string clientIpHeader = "X-Forwarded-For";
    std::int64_t maxPendingHeaders = 256; // sockets of every source that have not delivered their request head
    std::int64_t sourceMaxConnections = 64; // per client source, counted from the request head on
    std::int64_t sourceMaxPendingConnections = 8;
    int sourceV6PrefixBits = 64;
    std::int64_t userMaxConnections = 8;
    std::int64_t anonMaxConnections = 500; // anonymous connections, inside maxConnections
    // subscribe and unsubscribe ops one anonymous connection may put on the command ring (a protocol bound: a viewer
    // subscribes once; pings are answered on the I/O side)
    std::int64_t anonOpsPerSecond = 1;
    std::int64_t anonOpsBurst = 4;
    // The ops one signed-in connection may put on the command ring (subscribe, unsubscribe, ping). Protocol bounds, not
    // settings: a client subscribes once per connection and pings every 30 s or slower.
    std::int64_t userOpsPerSecond = 10;
    std::int64_t userOpsBurst = 50;
    // The resumes one user may ask for, over all its connections: each reads the event window on the duty thread. A
    // client resumes once per connection. The burst is at least four resumes for every connection the user may hold, so
    // all of them can reconnect at once.
    std::int64_t userResumesPerSecond = 2;
    std::int64_t userResumeBurst = 32;
    std::int64_t authTimeoutMs = 5000;
    std::int64_t demoRevalidateMs = 5000; // normally GATEWAY_TOKEN_CACHE_TTL_MS
    std::int64_t tokenStaleMs = TOKEN_STALE_DEFAULT_MS; // GATEWAY_TOKEN_STALE_MS
    std::int64_t demoChecksInFlight = 8; // rechecks with the users store at once; oe-stream: an eighth of STREAM_PG_QUEUE
    std::int64_t pingMs = 15'000;
    std::int64_t idleMs = 60'000;
    std::int64_t maxMessageBytes = 65'536;
    std::size_t handoverDepth = 64; // frames handed to a writer at once (a batching step; the bound is StreamCore's)
    std::size_t maxHeaderBytes = 8192;
    std::int64_t sendBufferBytes = 0; // SO_SNDBUF of each socket; 0 = the OS default
    std::string threadPrefix = "st";
};

// Close codes counted by /metrics (stream_ws_closed_total{code}); any other code is counted as "other".
inline constexpr std::array<std::uint16_t, 9> COUNTED_CLOSE_CODES = { 1000, 1001, 1006, 1008, 1009, 1011, 1013, 4001, 4003 };

struct WsCounters
{
    std::atomic<std::int64_t> connections{ 0 };
    std::atomic<std::uint64_t> refused{ 0 };        // closed at accept above STREAM_MAX_CONNECTIONS
    std::atomic<std::int64_t> pendingHeaders{ 0 };  // accepted sockets whose request head has not arrived
    std::atomic<std::uint64_t> headersRefused{ 0 }; // closed at accept above STREAM_MAX_PENDING_HEADERS
    std::atomic<std::uint64_t> sourceRefusedConnections{ 0 }; // above one client source's connection cap
    std::atomic<std::uint64_t> sourceRefusedPending{ 0 }; // above one client source's pre-auth connection cap
    std::atomic<std::uint64_t> userRefusedCapacity{ 0 }; // above one authenticated user's connection cap
    std::atomic<std::uint64_t> httpRefused{ 0 };    // answered over HTTP without an upgrade
    std::atomic<std::uint64_t> authFailed{ 0 };
    std::atomic<std::uint64_t> authRechecksUnanswered{ 0 }; // token rechecks the users store did not answer (asked again)
    std::atomic<std::int64_t> anonConnections{ 0 };       // anonymous connections held (stream_ws_anon_connections)
    std::atomic<std::uint64_t> anonRefusedCapacity{ 0 };  // anonymous first frames closed 1013 above the anonymous cap
    std::atomic<std::uint64_t> anonRefusedOps{ 0 };       // ops refused on an anonymous connection (error VALIDATION)
    std::atomic<std::uint64_t> opsRefused{ 0 };     // client ops refused because the command ring was full
    std::atomic<std::uint64_t> userOpsLimited{ 0 };     // ops of a signed-in connection above its rate
    std::atomic<std::uint64_t> userResumesLimited{ 0 }; // connections closed 1013 above their user's resume rate
    std::atomic<std::uint64_t> framesSent{ 0 };     // frames written to clients (stream_ws_frames_sent_total)
    std::array<std::atomic<std::uint64_t>, COUNTED_CLOSE_CODES.size() + 1> closed{}; // by COUNTED_CLOSE_CODES, then other
};

class WsServer
{
public:
    WsServer(WsServerSettings settings, Authenticator &auth, CommandRing &commands);
    ~WsServer();
    WsServer(const WsServer &) = delete;
    WsServer &operator=(const WsServer &) = delete;

    bool bind(std::string &error);
    std::uint16_t boundPort() const noexcept;
    void start();
    bool stop(std::int64_t boundMs);
    bool accepting() const noexcept { return m_accepting.load(std::memory_order_acquire); }
    const WsCounters &counters() const noexcept;
    TrustedProxyUse proxyUse() const noexcept;
    // GET /ready/edge (Admin.h edgeRoute): answered over HTTP before any upgrade, status and JSON body from `edge`
    // (method, target). Set once before start(); unset, the path is a 404 like any other.
    using EdgeAnswer = std::function<std::pair<unsigned, std::string>(std::string_view method, std::string_view target)>;
    void setEdge(EdgeAnswer edge);

    struct Impl;

private:
    std::unique_ptr<Impl> m_impl;
    std::atomic<bool> m_accepting{ false };
};

}}}

#endif
