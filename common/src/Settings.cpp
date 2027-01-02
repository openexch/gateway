#include "gateway/common/Settings.h"

#include <arpa/inet.h>
#include <sys/stat.h>

#include <algorithm>
#include <charconv>
#include <set>

#include "cluster_tools/client/IngressEndpoints.h"
#include "cluster_tools/runtime/DriverTimeout.h"
#include "gateway/common/PgConn.h"
#include "gateway/common/Rest.h"
#include "gateway/common/UserRecordFile.h"

// oe-gateway only (defaults from the settings table; none is a limit in code):
//   GATEWAY_TREASURY_CREDENTIAL unset (keyId:TREASURY:secretHex), GATEWAY_ALLOW_TREASURY_LANE 0: the lane is on only
//   with both; one without the other is refused. The lane also needs GATEWAY_FAUCET_MAX_AMOUNT (its caps live in this
//   process). GATEWAY_MAX_INFLIGHT 4096, GATEWAY_REQUEST_TIMEOUT_MS 5000, GATEWAY_MAX_BODY_BYTES 65536,
//   GATEWAY_PRINCIPAL_RATE 50/s + _BURST 100, GATEWAY_QUERY_RATE 100/s + _BURST 200, GATEWAY_QUERY_MIN_INTERVAL_MS 250,
//   GATEWAY_BULK_CANCEL_MAX 200, GATEWAY_READY_STALE_MS 3000, GATEWAY_READY_TIMEOUT_STREAK 5, GATEWAY_HASH_THREADS 1,
//   GATEWAY_HASH_QUEUE 32, GATEWAY_REGISTER_RATE 1/s + GATEWAY_REGISTER_BURST 5, GATEWAY_LOGIN_RATE 10/s +
//   GATEWAY_LOGIN_BURST 20, GATEWAY_AUTH_SOURCE_RATE 10/min + GATEWAY_AUTH_SOURCE_BURST 10 (per source address,
//   register and login together), GATEWAY_SOURCE_IPV6_PREFIX 64 (an IPv6 source's budget is shared by its /64; 1 to
//   128, the length of an address), GATEWAY_PBKDF2_ITERATIONS 600000 (OWASP; new password hashes; a stored hash keeps its own
//   count; at most 2^31-1, the PBKDF2 interface's bound), GATEWAY_MAX_HEADER_BYTES 8192 (the request header block,
//   above it 431), GATEWAY_HTTP_IDLE_TIMEOUT_MS 60000 (a connection silent this long, inside or between requests, is
//   closed), GATEWAY_TRUSTED_PROXIES required (no default: the same-host TLS terminator's address, IP or CIDR list;
//   `none` is refused, the listener being loopback only),
//   GATEWAY_CLIENT_IP_HEADER X-Forwarded-For, GATEWAY_CORS_ORIGINS none (explicit http(s) origins; '*' refused),
//   GATEWAY_PG_HISTORY_POOL 4, GATEWAY_PG_AUTH_POOL 2, GATEWAY_PG_STATEMENT_TIMEOUT_MS 2000, GATEWAY_PG_QUEUE 64,
//   GATEWAY_PG_RETRY_MS 1000 (after a failed connect, calls fail at once for this long; also the WARN interval),
//   GATEWAY_PG_SCHEMA_TIMEOUT_MS 600000 (one migration of the users schema, applied in the background after the start; at
//   least GATEWAY_PG_STATEMENT_TIMEOUT_MS),
//   GATEWAY_USER_RECORD_DIR and GATEWAY_USER_RECORD_CERTIFICATE (both or neither, with demo: the sealed second copy of
//   the users table, UserRecorder.h; a registration is then confirmed only when its record is on the disk),
//   GATEWAY_TOKEN_LOOKUP_RATE 60/min + GATEWAY_TOKEN_LOOKUP_BURST 20 (per source address: store lookups of bearer
//   tokens the cache does not hold), GATEWAY_TOKEN_LOOKUP_INFLIGHT half of GATEWAY_PG_QUEUE (such lookups waiting at
//   once; with demo it must stay below GATEWAY_PG_QUEUE, the correctness reason being that the rest of the queue is
//   what login, register and logout are guaranteed),
//   GATEWAY_HISTORY_LIMIT_DEFAULT 100 (<= _MAX), GATEWAY_HISTORY_LIMIT_MAX 1000 (a larger limit is 400),
//   GATEWAY_HISTORY_RETRY_AFTER_MS 60000 (Retry-After of 503 HISTORY_UNAVAILABLE), GATEWAY_HISTORY_BUSY_RETRY_AFTER_MS
//   1000 (Retry-After of 503 HISTORY_BUSY), GATEWAY_HISTORY_LAG_RETRY_AFTER_MS 1000 (Retry-After of the 503
//   HISTORY_UNAVAILABLE of GET /orders/{orderId} for an id above the projection's applied_order_id: not projected yet),
//   GATEWAY_HISTORY_STALE_MS 5000 (a history answer older than this says asOf.stale true; at or below the projector's
//   default head probe cadence, 1000, it is accepted with a boot WARN), GATEWAY_HISTORY_MAX_AGE_MS 0 (0 = off; when
//   set, above GATEWAY_HISTORY_STALE_MS, or the boot is refused: every history read older than it is 503
//   HISTORY_UNAVAILABLE), GATEWAY_HISTORY_PROBE_MS 5000 (the cadence of the history probe /health shows).
//   History is read when GATEWAY_PG_URL is set, on its own pool (GATEWAY_PG_HISTORY_POOL connections over a queue of
//   its own, sized GATEWAY_PG_QUEUE like the auth pool's), never the auth pool's connections;
//   GATEWAY_PG_STATEMENT_TIMEOUT_MS is also one history read's whole deadline, queue wait included,
//   GATEWAY_MONEY_PG_URL unset (the core money database, read-only, for GET /api/v2/balances/movements only; unset,
//   that route answers 503 MOVEMENTS_UNAVAILABLE and no other database stands in for it), GATEWAY_PG_MONEY_POOL 2
//   (its connections, over a queue of its own sized GATEWAY_PG_QUEUE; the statement timeout and retry spacing are the
//   GATEWAY_PG_* ones),
//   GATEWAY_FAUCET_MAX_AMOUNT none (assetId:amount,...; each amount a money decimal of at most 92233720368.54775807),
//   GATEWAY_FAUCET_RATE 1/s.
// oe-stream only:
//   STREAM_BALANCE_STREAM on|off (on), STREAM_EVENT_WINDOW 65536, STREAM_REPLAY_PAGE 1024, STREAM_GAP_BUFFER_EVENTS
//   65536, STREAM_QUERY_RATE 50/s + _BURST 10, STREAM_USER_LINGER_MS 30000, STREAM_HEAD_PROBE_MS 5000,
//   STREAM_READY_STALE_MS 15000, STREAM_HEARTBEAT_MS 5000, STREAM_WS_QUEUE_MESSAGES 2048, STREAM_WS_QUEUE_BYTES
//   2097152, STREAM_WS_QUEUE_TOTAL_BYTES 67108864 (every connection's queue together, not below STREAM_WS_QUEUE_BYTES),
//   STREAM_WS_AUTH_TIMEOUT_MS 5000, STREAM_WS_PING_MS 15000, STREAM_WS_IDLE_MS 60000, STREAM_PG_AUTH_POOL 1,
//   STREAM_REQUEST_TIMEOUT_MS 5000 (the deadline of one core query: a snapshot page, a balance read, a replay page, a
//   head probe), STREAM_WS_MAX_MESSAGE_BYTES 65536 (a client frame above it closes the connection, 1009),
//   STREAM_PG_QUEUE 64, STREAM_PG_STATEMENT_TIMEOUT_MS 2000, STREAM_PG_RETRY_MS 1000 (demo token lookups: the auth pool's
//   queue, statement timeout and reconnect spacing; at most half the queue waits for unknown tokens),
//   STREAM_TOKEN_LOOKUP_RATE 60/min + STREAM_TOKEN_LOOKUP_BURST 20 (per source address: store lookups of bearer tokens
//   the cache does not hold), STREAM_TRUSTED_PROXIES required (no default: the same-host TLS terminator's address,
//   IP or CIDR list; `none` is refused, the listener being loopback only), STREAM_CLIENT_IP_HEADER X-Forwarded-For,
//   STREAM_WS_SEND_BUFFER_BYTES unset (the kernel's send buffer of each WebSocket socket; unset leaves the OS default and
//   its autotuning, which can hold megabytes per connection before a slow reader reaches the outbound queue's bound),
//   STREAM_CORE_NODE_ENDPOINTS and STREAM_ME_NODE_ENDPOINTS unset (<memberId>@<host>:<port>,...: each core and matching
//   engine node's own HTTP endpoint, CLUSTER_PORT_BASE + nodeId x CLUSTER_PORT_STRIDE + 6, polled for the engine status
//   feed; unset = that block is all null),
//   STREAM_CORE_NODE_MACHINES and STREAM_ME_NODE_MACHINES unset (<memberId>@<type>;<vcpu>;<memoryMiB>;<zone>,...: the
//   machine each of those nodes runs on, shown in the engine frame and so PUBLIC to anyone who can open the stream. A
//   part may be empty (unknown), not all four; type and zone 1 to 63 of [A-Za-z0-9._-], vcpu 1 to 4096, memoryMiB 1 to
//   67108864; every member id is one the matching _NODE_ENDPOINTS lists, a listed node may have no entry),
//   STREAM_ENGINE_POLL_MS 1000 (one round of GET /health and GET /metrics on every configured node),
//   STREAM_ENGINE_POLL_TIMEOUT_MS 500 (one request's deadline; a node that misses it is unreachable for that round),
//   STREAM_ENGINE_FRAME_MIN_MS 1000 (the rate cap of the engine frame: a changed frame waits until the last one is this
//   old), STREAM_ENGINE_MAX_BODY_BYTES 1048576 (a node's answer above it counts as no answer).
//   STREAM_MAX_PENDING_HEADERS 256 (sockets of every source together that have not delivered their request head; the
//   only bound before the head, since the client source is read from it), STREAM_SOURCE_MAX_CONNECTIONS 64
//   (connections from one client source, counted from the request head on), STREAM_SOURCE_MAX_PENDING 8 (pre-auth
//   connections inside that source's cap), STREAM_SOURCE_IPV6_PREFIX 64 (IPv6 addresses share their source quota by
//   prefix), STREAM_USER_MAX_CONNECTIONS 8 (established connections for one authenticated user),
//   STREAM_ANON_MAX_CONNECTIONS 500 (signed-out connections that receive the engine status only; a share of
//   STREAM_MAX_CONNECTIONS, so it must be below it), STREAM_ANON_WS_QUEUE_MESSAGES 8, STREAM_ANON_WS_QUEUE_BYTES 65536
//   (the outbound bound of such a connection: 4001 at the bound).
//   Pairs: STREAM_READY_STALE_MS above STREAM_HEAD_PROBE_MS, STREAM_WS_PING_MS below STREAM_WS_IDLE_MS,
//   STREAM_MAX_PENDING_HEADERS, source and user connection caps below STREAM_MAX_CONNECTIONS, STREAM_SOURCE_MAX_PENDING below
//   STREAM_SOURCE_MAX_CONNECTIONS, STREAM_ANON_MAX_CONNECTIONS below STREAM_MAX_CONNECTIONS.

namespace openexchange { namespace gateway {

namespace cl = cluster_tools::client;
namespace rt = cluster_tools::runtime;

namespace {

constexpr std::int64_t DEMO_ASSET_ID_END = 1000; // asset ids are dense from 0, at most 1,000 of them

// Something exists at `path` (a file, a directory, a dangling symlink): the probe answers "is it a directory", this
// tells "missing" from "something else is there".
bool pathExists(const std::string &path)
{
    struct stat st{};
    return 0 == ::lstat(path.c_str(), &st);
}

bool isIpv4(const std::string &host)
{
    in_addr a{};
    return 1 == ::inet_pton(AF_INET, host.c_str(), &a);
}

bool isIpv6(const std::string &host)
{
    in6_addr a{};
    return 1 == ::inet_pton(AF_INET6, host.c_str(), &a);
}

bool isLoopback(const std::string &host)
{
    if ("localhost" == host)
    {
        return true;
    }
    in_addr a4{};
    if (1 == ::inet_pton(AF_INET, host.c_str(), &a4))
    {
        return 127 == (ntohl(a4.s_addr) >> 24);
    }
    in6_addr a6{};
    return 1 == ::inet_pton(AF_INET6, host.c_str(), &a6) && IN6_IS_ADDR_LOOPBACK(&a6);
}

// host:port (IPv6 as [addr]:port); port 0..65535 (0 = ephemeral, logged at bind).
std::optional<Bind> parseBind(const std::string &text, bool ipv4Only, std::string &why)
{
    const std::size_t colon = text.rfind(':');
    if (std::string::npos == colon || 0 == colon || colon + 1 >= text.size())
    {
        why = "host:port";
        return std::nullopt;
    }
    Bind b;
    b.text = text;
    b.host = text.substr(0, colon);
    if (b.host.size() > 2 && '[' == b.host.front() && ']' == b.host.back())
    {
        b.host = b.host.substr(1, b.host.size() - 2);
        if (!isIpv6(b.host))
        {
            why = "host:port with a valid IPv6 address in brackets";
            return std::nullopt;
        }
    }
    const std::string h = "localhost" == b.host ? "127.0.0.1" : b.host;
    if (ipv4Only && !isIpv4(h))
    {
        why = "host:port with an IPv4 address (or localhost)";
        return std::nullopt;
    }
    const std::string port = text.substr(colon + 1);
    int p = -1;
    const auto r = std::from_chars(port.data(), port.data() + port.size(), p);
    if (r.ec != std::errc() || r.ptr != port.data() + port.size() || p < 0 || p > 65535 || '+' == port.front())
    {
        why = "host:port with a port in 0..65535";
        return std::nullopt;
    }
    b.port = static_cast<std::uint16_t>(p);
    return b;
}

void credentialSetting(SettingsReader &r, const std::string &name, cl::SessionClass want, bool required,
    std::optional<cl::CoreCredentials> &out)
{
    const std::string form = std::string("keyId:") + cl::nameOf(want) + ":secretHex";
    const std::optional<std::string> spec = r.raw(name);
    if (!spec)
    {
        if (required)
        {
            r.problem(name + " is required (no default): " + form);
        }
        else
        {
            r.record(name, "(unset)", "unset");
        }
        return;
    }
    if (spec->empty())
    {
        r.problem(name + (required ? " is required (no default): " : " is set but empty (unset it, or give ") + form +
            (required ? "" : ")"));
        return;
    }
    const cl::CredentialsResult parsed = cl::parseCoreCredentials(*spec);
    if (!parsed.ok())
    {
        r.problem(name + ": " + parsed.error);
        return;
    }
    if (want != parsed.credentials.sessionClass)
    {
        r.problem(name + " is a " + cl::nameOf(parsed.credentials.sessionClass) + " credential; this process needs " +
            cl::nameOf(want));
        return;
    }
    r.record(name, std::to_string(parsed.credentials.keyId) + ":" + cl::nameOf(want) + ":(redacted)", "set");
    out = parsed.credentials;
}

// mtu: decimal, a multiple of 32 (Aeron's frame alignment), 32..65504 (the largest such below the UDP payload limit).
bool isChannelMtu(const std::string &v)
{
    if (v.empty() || '0' == v.front())
    {
        return false;
    }
    std::int64_t n = 0;
    const auto r = std::from_chars(v.data(), v.data() + v.size(), n);
    return r.ec == std::errc() && r.ptr == v.data() + v.size() && n >= 32 && n <= 65'504 && 0 == n % 32;
}

// term-length: a power of two in 64k..1g, decimal with an optional k, m or g suffix (either case).
bool isChannelTermLength(const std::string &v)
{
    if (v.empty())
    {
        return false;
    }
    std::int64_t unit = 1;
    std::size_t digits = v.size();
    switch (v.back())
    {
        case 'k': case 'K': unit = 1024LL; --digits; break;
        case 'm': case 'M': unit = 1024LL * 1024; --digits; break;
        case 'g': case 'G': unit = 1024LL * 1024 * 1024; --digits; break;
        default: break;
    }
    if (0 == digits || '0' == v.front() || digits > 10)
    {
        return false;
    }
    std::int64_t n = 0;
    const auto r = std::from_chars(v.data(), v.data() + digits, n);
    if (r.ec != std::errc() || r.ptr != v.data() + digits)
    {
        return false;
    }
    const std::int64_t bytes = n * unit;
    return bytes >= 64LL * 1024 && bytes <= 1024LL * 1024 * 1024 && 0 == (bytes & (bytes - 1));
}

void checkChannel(SettingsReader &r, const std::string &name, const std::string &uri, bool response)
{
    std::string error;
    const auto params = channelParams(uri, error);
    if (!params)
    {
        r.problem(name + ": " + error);
        return;
    }
    // the exact parameter set: an ingress base channel takes term-length and mtu, a response channel endpoint,
    // term-length and mtu; each is required, any other parameter (or one named twice) is refused
    const std::vector<const char *> want = response ? std::vector<const char *>{ "endpoint", "term-length", "mtu" }
                                                    : std::vector<const char *>{ "term-length", "mtu" };
    std::set<std::string> keys;
    bool refused = false;
    for (const auto &kv : *params)
    {
        bool allowed = false;
        for (const char *k : want)
        {
            allowed = allowed || kv.first == k;
        }
        if (!allowed)
        {
            r.problem(name + ": parameter '" + kv.first + "' is not taken (" +
                (response ? "endpoint, term-length and mtu" : "term-length and mtu") + " only), got '" + uri + "'");
            refused = true;
            continue;
        }
        if (!keys.insert(kv.first).second)
        {
            r.problem(name + ": parameter '" + kv.first + "' is given twice in '" + uri + "'");
            refused = true;
            continue;
        }
        if ("mtu" == kv.first && !isChannelMtu(kv.second))
        {
            r.problem(name + ": mtu must be a decimal multiple of 32 in 32..65504 (the core members' value, 8192 in "
                "the pinned driver properties), got '" + kv.second + "'");
        }
        if ("term-length" == kv.first && !isChannelTermLength(kv.second))
        {
            r.problem(name + ": term-length must be a power of two in 64k..1g (decimal, optional k, m or g suffix), "
                "got '" + kv.second + "'");
        }
    }
    std::string missing;
    for (const char *k : want)
    {
        if (0 == keys.count(k))
        {
            missing += missing.empty() ? k : std::string(", ") + k;
        }
    }
    if (!missing.empty())
    {
        r.problem(name + " must name " + (response ? "endpoint, term-length and mtu" : "term-length and mtu") +
            " explicitly (missing: " + missing + "), got '" + uri + "'");
        return;
    }
    if (refused)
    {
        return;
    }
    if (response)
    {
        cl::ClientSettings s;
        s.ingressEndpoints = "0=127.0.0.1:1";
        s.ingressChannel = "aeron:udp";
        s.responseChannel = uri;
        s.credentials.assign(cl::CoreCredentials::ENCODED_LENGTH, 1);
        if (const std::string e = cl::validate(s); !e.empty())
        {
            r.problem(name + ": " + e);
        }
    }
    else if (const std::string e = cl::validateIngressBaseChannel(uri); !e.empty())
    {
        r.problem(name + ": " + e);
    }
}

void parseDriverSettingsImpl(SettingsReader &r, const std::string &P, const rt::DirProbe &probe, CommonSettings &c)
{
    // driver mode first, then its keys, strict in both directions
    const int mode = r.choice(P + "_DRIVER_MODE", { "embedded", "external" }, -1);
    c.driverMode = 0 == mode ? DriverMode::EMBEDDED : 1 == mode ? DriverMode::EXTERNAL : DriverMode::UNSET;
    const std::optional<std::string> aeronDir = r.raw("AERON_DIR");
    const std::optional<std::string> driverDir = r.raw(P + "_DRIVER_DIR");
    if (DriverMode::EXTERNAL == c.driverMode)
    {
        // A path that does not exist (yet) is not a configuration problem: after a reboot, or when aeronmd starts
        // later, it is "no driver", and the connect below waits the driver timeout and exits 70 (systemd restarts
        // it). Only the form of the path is refused here: empty, relative, or an existing non-directory.
        if (!aeronDir || aeronDir->empty())
        {
            r.problem("AERON_DIR is required with " + P + "_DRIVER_MODE=external (the host aeronmd's directory)");
        }
        else if ('/' != aeronDir->front())
        {
            r.problem("AERON_DIR must be an absolute path, got '" + *aeronDir + "'");
        }
        else if (!probe.isDirectory(*aeronDir) && pathExists(*aeronDir))
        {
            r.problem("AERON_DIR " + *aeronDir + " exists and is not a directory");
        }
        else
        {
            c.aeronDir = *aeronDir;
            r.record("AERON_DIR", *aeronDir, "set");
        }
        if (driverDir)
        {
            r.problem(P + "_DRIVER_DIR is set but " + P + "_DRIVER_MODE=external uses the host aeronmd at AERON_DIR: "
                "remove it");
        }
    }
    else if (DriverMode::EMBEDDED == c.driverMode)
    {
        const std::string key = P + "_DRIVER_DIR";
        if (!driverDir || driverDir->empty())
        {
            r.problem(key + " is required with " + P + "_DRIVER_MODE=embedded (the parent of the per-instance driver dir)");
        }
        else if ('/' != driverDir->front())
        {
            r.problem(key + " must be an absolute path, got '" + *driverDir + "'");
        }
        else if (!probe.isDirectory(*driverDir))
        {
            r.problem(key + " " + *driverDir + " is not an existing directory");
        }
        else if (!probe.isWritable(*driverDir))
        {
            r.problem(key + " " + *driverDir + " is not writable");
        }
        else
        {
            c.driverDir = *driverDir;
            r.record(key, *driverDir, "set");
        }
        if (aeronDir)
        {
            r.problem("AERON_DIR is set but " + P + "_DRIVER_MODE=embedded starts its own driver: remove it");
        }
    }
    {
        const std::string key = P + "_DRIVER_TIMEOUT_MS";
        const std::optional<std::string> raw = r.raw(key);
        if (!raw)
        {
            r.record(key, std::to_string(c.driverTimeoutMs), "default");
        }
        else if (raw->empty())
        {
            r.problem(key + " is set but empty (unset it, or give the media driver timeout in ms, " +
                std::to_string(rt::DRIVER_TIMEOUT_MIN_MS) + ".." + std::to_string(rt::DRIVER_TIMEOUT_MAX_MS) + ")");
        }
        else
        {
            std::string error;
            const auto timeout = rt::parseDriverTimeoutMs(key.c_str(), raw->c_str(), error);
            if (timeout)
            {
                c.driverTimeoutMs = *timeout;
                r.record(key, *raw, "set");
            }
            else
            {
                r.problem(error);
            }
        }
    }
}

void parseCommon(SettingsReader &r, Role role, const rt::DirProbe &probe, CommonSettings &c)
{
    const std::string P = Role::GATEWAY == role ? "GATEWAY" : "STREAM";

    parseDriverSettingsImpl(r, P, probe, c);

    c.coreIngress = r.requiredString(P + "_CORE_INGRESS", "the core members, id=host:port,...");
    if (!c.coreIngress.empty())
    {
        const cl::ParsedEndpoints endpoints = cl::parseIngressEndpoints(c.coreIngress);
        if (!endpoints.ok())
        {
            r.problem(P + "_CORE_INGRESS: " + endpoints.error);
        }
    }
    c.ingressChannel = r.requiredString(P + "_CORE_INGRESS_CHANNEL",
        "a full aeron:udp URI naming term-length and mtu, e.g. aeron:udp?term-length=4m|mtu=8192");
    if (!c.ingressChannel.empty())
    {
        checkChannel(r, P + "_CORE_INGRESS_CHANNEL", c.ingressChannel, false);
    }
    c.responseChannel = r.requiredString(P + "_CORE_RESPONSE_CHANNEL",
        "a full aeron:udp URI naming endpoint, term-length and mtu, e.g. "
        "aeron:udp?endpoint=10.0.0.5:0|term-length=4m|mtu=8192");
    if (!c.responseChannel.empty())
    {
        checkChannel(r, P + "_CORE_RESPONSE_CHANNEL", c.responseChannel, true);
    }
    {
        std::optional<cl::CoreCredentials> creds;
        credentialSetting(r, "CORE_AUTH_CREDENTIAL", cl::SessionClass::GATEWAY, true, creds);
        if (creds)
        {
            c.credentials = *creds;
        }
    }
    c.instanceId = r.requiredPositive(P + "_INSTANCE_ID");
    parseEnvironmentId(r, P + "_ENVIRONMENT_ID", c.environmentId);

    const std::string publicKey = Role::GATEWAY == role ? "GATEWAY_HTTP_BIND" : "STREAM_WS_BIND";
    const std::string adminKey = P + "_ADMIN_BIND";
    const std::string publicText = r.requiredString(publicKey, "host:port of the public listener");
    const std::string adminText = r.requiredString(adminKey, "host:port of the admin listener (IPv4)");
    bool bindsOk = true;
    if (!publicText.empty())
    {
        std::string why;
        if (const auto b = parseBind(publicText, false, why))
        {
            c.publicBind = *b;
            if (!isLoopback(b->host))
            {
                r.problem(publicKey + " must bind a loopback address behind a same-host TLS terminator, got '" +
                    publicText + "'");
                bindsOk = false;
            }
        }
        else
        {
            r.problem(publicKey + " must be " + why + ", got '" + publicText + "'");
            bindsOk = false;
        }
    }
    if (!adminText.empty())
    {
        std::string why;
        if (const auto b = parseBind(adminText, true, why))
        {
            c.adminBind = *b;
        }
        else
        {
            r.problem(adminKey + " must be " + why + ", got '" + adminText + "'");
            bindsOk = false;
        }
    }
    // The same port is the same listener when the hosts are equal (localhost read as 127.0.0.1) or either side is a
    // wildcard: a wildcard listener takes the port on every address.
    const auto normalHost = [](const std::string &h) { return "localhost" == h ? std::string("127.0.0.1") : h; };
    const auto wildcard = [](const std::string &h) { return "0.0.0.0" == h || "::" == h; };
    if (bindsOk && !publicText.empty() && !adminText.empty() && 0 != c.adminBind.port &&
        c.adminBind.port == c.publicBind.port &&
        (normalHost(c.adminBind.host) == normalHost(c.publicBind.host) || wildcard(c.adminBind.host) ||
            wildcard(c.publicBind.host)))
    {
        r.problem(adminKey + " and " + publicKey + " name the same listener (" + adminText + "): the admin endpoints "
            "never bind to the public listener");
    }

    c.ioThreads = r.positive(P + "_IO_THREADS", c.ioThreads);
    c.idle = readIdleMode(r, P + "_IDLE");
    c.commandRing = r.positive(P + "_COMMAND_RING", c.commandRing);
    c.maxConnections = r.positive(P + "_MAX_CONNECTIONS", c.maxConnections);
    c.dutyWatchdogMs = r.positive(P + "_DUTY_WATCHDOG_MS", c.dutyWatchdogMs);
    c.stopTimeoutMs = r.positive(P + "_STOP_TIMEOUT_MS", c.stopTimeoutMs);
    c.statusIntervalMs = r.positive(P + "_STATUS_INTERVAL_MS", c.statusIntervalMs);
    c.reconnectDelayMs = r.positive(P + "_RECONNECT_DELAY_MS", c.reconnectDelayMs);
    c.registerResendMs = r.positive(P + "_REGISTER_RESEND_MS", c.registerResendMs);
    {
        const std::string key = P + "_EMBEDDED_RETRY_MS";
        if (DriverMode::EXTERNAL == c.driverMode && r.isSet(key))
        {
            r.problem(key + " is set but " + P + "_DRIVER_MODE=external starts no driver: remove it");
        }
        else
        {
            c.embeddedRetryMs = r.positive(key, c.embeddedRetryMs);
        }
    }

    // auth modes and the keys each one needs (read here because both binaries enforce them at boot)
    c.allowDevAuth = r.flag01("GATEWAY_ALLOW_DEV_AUTH", false);
    c.apiKeysFile = r.optionalString("GATEWAY_API_KEYS_FILE", "the path of the key:userId file");
    c.jwtSecretFile = r.optionalString("GATEWAY_JWT_SECRET_FILE", "the path of the HS256 secret file");
    c.pgUrl = r.optionalString("GATEWAY_PG_URL", "postgresql://...", true);
    if (c.pgUrl)
    {
        checkPgUrl(r, "GATEWAY_PG_URL", *c.pgUrl);
    }
    c.tokenCacheTtlMs = r.positive("GATEWAY_TOKEN_CACHE_TTL_MS", c.tokenCacheTtlMs);
    c.tokenStaleMs = r.positive("GATEWAY_TOKEN_STALE_MS", c.tokenStaleMs);
    if (c.tokenStaleMs > TOKEN_STALE_MAX_MS)
    {
        r.problem("GATEWAY_TOKEN_STALE_MS must be at most " + std::to_string(TOKEN_STALE_MAX_MS) + ", got " +
            std::to_string(c.tokenStaleMs) + ": while the users store cannot answer, a token logged out on another "
            "gateway is served this long");
    }
    // Within the TTL a token is served without asking the store, so a longer TTL would undo the stale bound.
    if (c.tokenCacheTtlMs > c.tokenStaleMs)
    {
        r.problem("GATEWAY_TOKEN_CACHE_TTL_MS (" + std::to_string(c.tokenCacheTtlMs) + ") must not be above "
            "GATEWAY_TOKEN_STALE_MS (" + std::to_string(c.tokenStaleMs) + "): a cached token is served that long without "
            "asking the users store");
    }
    // A second spelling of the stale bound is refused by name, with the name to use, in both binaries.
    if (r.isSet("GATEWAY_TOKEN_CACHE_STALE_MS"))
    {
        r.problem("GATEWAY_TOKEN_CACHE_STALE_MS is not read: use GATEWAY_TOKEN_STALE_MS (the stale bound of the token "
            "cache)");
    }
    const std::string modesKey = P + "_AUTH_MODES";
    const std::string modes = r.requiredString(modesKey, "a list of demo, api-key, jwt, dev (comma-separated)");
    if (!modes.empty())
    {
        const auto items = splitList(modes);
        if (!items)
        {
            r.problem(modesKey + " must be a comma-separated list with no empty item, got '" + modes + "'");
        }
        else
        {
            for (const std::string &m : *items)
            {
                const unsigned bit = "demo" == m ? auth_mode::DEMO : "api-key" == m ? auth_mode::API_KEY
                    : "jwt" == m ? auth_mode::JWT : "dev" == m ? auth_mode::DEV : 0u;
                if (0 == bit)
                {
                    r.problem(modesKey + ": unknown mode '" + m + "' (demo, api-key, jwt, dev)");
                }
                else if (0 != (c.authModes & bit))
                {
                    r.problem(modesKey + ": mode '" + m + "' is listed twice");
                }
                c.authModes |= bit;
            }
            if (0 != (c.authModes & auth_mode::DEV) && !c.allowDevAuth)
            {
                r.problem(modesKey + " lists dev, which needs GATEWAY_ALLOW_DEV_AUTH=1 (never in production)");
            }
            if (0 != (c.authModes & auth_mode::API_KEY) && !c.apiKeysFile && !r.isSet("GATEWAY_API_KEYS_FILE"))
            {
                r.problem(modesKey + " lists api-key, which needs GATEWAY_API_KEYS_FILE");
            }
            if (0 != (c.authModes & auth_mode::JWT) && !c.jwtSecretFile && !r.isSet("GATEWAY_JWT_SECRET_FILE"))
            {
                r.problem(modesKey + " lists jwt, which needs GATEWAY_JWT_SECRET_FILE");
            }
            if (0 != (c.authModes & auth_mode::DEMO) && !c.pgUrl && !r.isSet("GATEWAY_PG_URL"))
            {
                r.problem(modesKey + " lists demo, which needs GATEWAY_PG_URL");
            }
        }
    }
}

void checkProxies(SettingsReader &r, const std::string &key, const std::optional<std::string> &value,
    std::vector<std::string> &out)
{
    if (!value)
    {
        return;
    }
    const auto items = splitList(*value);
    if (!items)
    {
        r.problem(key + " must be a comma-separated list with no empty item");
        return;
    }
    for (const std::string &item : *items)
    {
        const std::size_t slash = item.find('/');
        const std::string addr = item.substr(0, slash);
        const bool v4 = isIpv4(addr);
        const bool v6 = !v4 && isIpv6(addr);
        bool ok = v4 || v6;
        if (ok && std::string::npos != slash)
        {
            const std::string bits = item.substr(slash + 1);
            int n = -1;
            const auto res = std::from_chars(bits.data(), bits.data() + bits.size(), n);
            ok = res.ec == std::errc() && res.ptr == bits.data() + bits.size() && !bits.empty() && '+' != bits.front() &&
                n >= 0 && n <= (v4 ? 32 : 128);
        }
        if (!ok)
        {
            r.problem(key + ": '" + item + "' is not an IP address or CIDR block");
        }
        else
        {
            out.push_back(item);
        }
    }
}

bool isHeaderToken(const std::string &s)
{
    if (s.empty())
    {
        return false;
    }
    for (const char ch : s)
    {
        const bool ok = (ch >= 'A' && ch <= 'Z') || (ch >= 'a' && ch <= 'z') || (ch >= '0' && ch <= '9') || '-' == ch;
        if (!ok)
        {
            return false;
        }
    }
    return true;
}

bool isOrigin(const std::string &s)
{
    std::string rest;
    if (0 == s.rfind("https://", 0))
    {
        rest = s.substr(8);
    }
    else if (0 == s.rfind("http://", 0))
    {
        rest = s.substr(7);
    }
    else
    {
        return false;
    }
    if (rest.empty())
    {
        return false;
    }
    for (const char ch : rest)
    {
        if ('/' == ch || '*' == ch || ' ' == ch || '?' == ch || '#' == ch)
        {
            return false;
        }
    }
    return true;
}

bool isDecimalAmount(const std::string &s)
{
    const std::size_t dot = s.find('.');
    const std::string whole = s.substr(0, dot);
    if (whole.empty())
    {
        return false;
    }
    for (const char ch : whole)
    {
        if (ch < '0' || ch > '9')
        {
            return false;
        }
    }
    bool nonZero = std::string::npos != whole.find_first_not_of('0');
    if (std::string::npos != dot)
    {
        const std::string frac = s.substr(dot + 1);
        if (frac.empty() || frac.size() > 8)
        {
            return false;
        }
        for (const char ch : frac)
        {
            if (ch < '0' || ch > '9')
            {
                return false;
            }
        }
        nonZero = nonZero || std::string::npos != frac.find_first_not_of('0');
    }
    return nonZero;
}

}

void parseDriverSettings(SettingsReader &r, const std::string &prefix, const rt::DirProbe &probe, CommonSettings &c)
{
    parseDriverSettingsImpl(r, prefix, probe, c);
}

IdleMode readIdleMode(SettingsReader &r, const std::string &key)
{
    const std::optional<std::string> value = r.raw(key);
    std::string error;
    const std::optional<IdleMode> mode = rt::parseIdleModeSetting(key.c_str(), value.has_value(), value.value_or(""),
        error);
    if (!mode)
    {
        r.problem(error);
        return IdleMode::BACKOFF;
    }
    r.record(key, rt::idleModeName(*mode), value ? "set" : "default");
    return *mode;
}

void checkSessionChannel(SettingsReader &r, const std::string &name, const std::string &uri, bool response)
{
    checkChannel(r, name, uri, response);
}

std::optional<Bind> parseBindText(const std::string &text, bool ipv4Only, std::string &why)
{
    return parseBind(text, ipv4Only, why);
}

void parseTrustedProxies(SettingsReader &r, const std::string &key, const std::string &bindKey, bool publicLoopback,
    std::vector<std::string> &out)
{
    const std::optional<std::string> value = r.raw(key);
    if (!value || value->empty())
    {
        r.problem(key + " is required (no default): the addresses of the proxies in front of this process (IP "
            "addresses or CIDR blocks; a peer inside them is a proxy and the client is read from the client-IP header), "
            "or none when the TCP peer is the client");
        return;
    }
    if ("none" == *value)
    {
        if (publicLoopback)
        {
            r.problem(key + ": none is refused because " + bindKey + " binds a loopback address: every peer is a "
                "same-host proxy, never the client; list the proxy's address (e.g. 127.0.0.1)");
            return;
        }
        r.record(key, "none", "set");
        return;
    }
    r.record(key, *value, "set");
    checkProxies(r, key, value, out);
}

bool isLoopbackHost(const std::string &host)
{
    return isLoopback(host);
}

void parseEnvironmentId(SettingsReader &r, const std::string &key, std::string &out)
{
    const std::optional<std::string> id = r.optionalString(key, "the environment's id, a DNS label");
    if (!id)
    {
        return;
    }
    bool ok = !id->empty() && id->size() <= 63 && '-' != id->front() && '-' != id->back();
    for (const char ch : *id)
    {
        ok = ok && (('a' <= ch && ch <= 'z') || ('0' <= ch && ch <= '9') || '-' == ch);
    }
    if (!ok)
    {
        r.problem(key + " must be a DNS label (a-z, 0-9, '-', 1 to 63 characters, no '-' at either end), got '" + *id +
            "'");
        return;
    }
    out = *id;
}

void parseClientIpHeader(SettingsReader &r, const std::string &key, std::string &out)
{
    const std::optional<std::string> header = r.raw(key);
    if (!header)
    {
        r.record(key, out, "default");
    }
    else if (!isHeaderToken(*header))
    {
        r.problem(key + " must be an HTTP header name (letters, digits, '-'), got '" + *header + "'");
    }
    else
    {
        out = *header;
        r.record(key, *header, "set");
    }
}

const char *driverModeName(DriverMode mode) noexcept
{
    switch (mode)
    {
        case DriverMode::EMBEDDED: return "embedded";
        case DriverMode::EXTERNAL: return "external";
        case DriverMode::UNSET: break;
    }
    return "unset";
}

std::optional<std::vector<std::pair<std::string, std::string>>> channelParams(const std::string &uri, std::string &error)
{
    if (0 != uri.rfind("aeron:udp", 0))
    {
        error = "must be an aeron:udp URI, got '" + uri + "'";
        return std::nullopt;
    }
    std::vector<std::pair<std::string, std::string>> out;
    if (uri.size() == 9)
    {
        return out;
    }
    if ('?' != uri[9] || uri.size() == 10)
    {
        error = "must be aeron:udp?key=value|key=value, got '" + uri + "'";
        return std::nullopt;
    }
    const auto items = [&]() {
        std::vector<std::string> v;
        std::size_t start = 10;
        for (;;)
        {
            const std::size_t bar = uri.find('|', start);
            v.push_back(uri.substr(start, std::string::npos == bar ? std::string::npos : bar - start));
            if (std::string::npos == bar)
            {
                return v;
            }
            start = bar + 1;
        }
    }();
    for (const std::string &item : items)
    {
        const std::size_t eq = item.find('=');
        if (std::string::npos == eq || 0 == eq || eq + 1 == item.size())
        {
            error = "parameter '" + item + "' is not key=value in '" + uri + "'";
            return std::nullopt;
        }
        out.emplace_back(item.substr(0, eq), item.substr(eq + 1));
    }
    return out;
}

cl::ClientSettings sessionClientSettings(const CommonSettings &settings, const char *processName)
{
    cl::ClientSettings s;
    s.ingressEndpoints = settings.coreIngress;
    s.ingressChannel = settings.ingressChannel;
    s.responseChannel = settings.responseChannel;
    s.credentials = settings.credentials.encode();
    s.clientName = std::string(processName) + " identity=" + std::to_string(settings.instanceId);
    return s;
}

ParseResult<GatewaySettings> parseGatewaySettings(const Environment &env, const rt::DirProbe &probe)
{
    ParseResult<GatewaySettings> out;
    SettingsReader r(env);
    GatewaySettings &g = out.settings;
    parseCommon(r, Role::GATEWAY, probe, g.common);

    credentialSetting(r, "GATEWAY_TREASURY_CREDENTIAL", cl::SessionClass::TREASURY, false, g.treasuryCredentials);
    // Distinct names make older binaries refuse settings they cannot enforce.
    // Legacy mode 1 grants the entire manual cap at registration.
    const int lane = r.choice("GATEWAY_ALLOW_TREASURY_LANE",
        { "0", "1", "manual-devbox", "manual-test", "funded-devbox", "funded-test" }, 0);
    g.manualDemoTransfers = lane == 2 || lane == 3;
    g.fundedDemo = lane == 4 || lane == 5;
    g.allowTreasuryLane = lane == 1 || g.namedDemoAssets();
    if (g.namedDemoAssets() && g.common.environmentId.empty())
    {
        r.problem("named demo balances require GATEWAY_ENVIRONMENT_ID");
    }
    const bool credentialGiven = r.isSet("GATEWAY_TREASURY_CREDENTIAL");
    if (credentialGiven && !g.allowTreasuryLane)
    {
        r.problem("GATEWAY_TREASURY_CREDENTIAL is set without an enabled GATEWAY_ALLOW_TREASURY_LANE mode: a TREASURY key can credit "
            "and debit any user; the lane is on only with both");
    }
    if (g.allowTreasuryLane && !credentialGiven)
    {
        r.problem("an enabled GATEWAY_ALLOW_TREASURY_LANE needs GATEWAY_TREASURY_CREDENTIAL (keyId:TREASURY:secretHex)");
    }
    g.maxInflight = r.positive("GATEWAY_MAX_INFLIGHT", g.maxInflight);
    g.requestTimeoutMs = r.positive("GATEWAY_REQUEST_TIMEOUT_MS", g.requestTimeoutMs);
    g.maxBodyBytes = r.positive("GATEWAY_MAX_BODY_BYTES", g.maxBodyBytes);
    g.principalRate = r.rate("GATEWAY_PRINCIPAL_RATE", "50/s");
    g.principalBurst = r.positive("GATEWAY_PRINCIPAL_BURST", g.principalBurst);
    g.queryRate = r.rate("GATEWAY_QUERY_RATE", "100/s");
    g.queryBurst = r.positive("GATEWAY_QUERY_BURST", g.queryBurst);
    g.queryMinIntervalMs = r.positive("GATEWAY_QUERY_MIN_INTERVAL_MS", g.queryMinIntervalMs);
    g.bulkCancelMax = r.positive("GATEWAY_BULK_CANCEL_MAX", g.bulkCancelMax);
    g.readyStaleMs = r.positive("GATEWAY_READY_STALE_MS", g.readyStaleMs);
    g.readyTimeoutStreak = r.positive("GATEWAY_READY_TIMEOUT_STREAK", g.readyTimeoutStreak);
    g.hashThreads = r.positive("GATEWAY_HASH_THREADS", g.hashThreads);
    g.hashQueue = r.positive("GATEWAY_HASH_QUEUE", g.hashQueue);
    g.registerRate = r.rate("GATEWAY_REGISTER_RATE", "1/s");
    g.registerBurst = r.positive("GATEWAY_REGISTER_BURST", g.registerBurst);
    g.loginRate = r.rate("GATEWAY_LOGIN_RATE", "10/s");
    g.loginBurst = r.positive("GATEWAY_LOGIN_BURST", g.loginBurst);
    g.authSourceRate = r.rate("GATEWAY_AUTH_SOURCE_RATE", "10/min");
    g.authSourceBurst = r.positive("GATEWAY_AUTH_SOURCE_BURST", g.authSourceBurst);
    g.edgeReadySourceRate = r.rate("GATEWAY_EDGE_READY_SOURCE_RATE", "10/s");
    g.edgeReadySourceBurst = r.positive("GATEWAY_EDGE_READY_SOURCE_BURST", g.edgeReadySourceBurst);
    g.sourceV6PrefixBits = r.positive("GATEWAY_SOURCE_IPV6_PREFIX", g.sourceV6PrefixBits);
    if (g.sourceV6PrefixBits > 128)
    {
        r.problem("GATEWAY_SOURCE_IPV6_PREFIX is a prefix length of an IPv6 address (1 to 128), got " +
            std::to_string(g.sourceV6PrefixBits));
    }
    g.pbkdf2Iterations = r.positive("GATEWAY_PBKDF2_ITERATIONS", g.pbkdf2Iterations);
    if (g.pbkdf2Iterations > 0x7fffffffLL)
    {
        r.problem("GATEWAY_PBKDF2_ITERATIONS must fit PBKDF2's 31-bit round count (at most 2147483647), got " +
            std::to_string(g.pbkdf2Iterations));
    }
    g.maxHeaderBytes = r.positive("GATEWAY_MAX_HEADER_BYTES", g.maxHeaderBytes);
    if (g.maxHeaderBytes > 0xffffffffLL)
    {
        r.problem("GATEWAY_MAX_HEADER_BYTES must fit the parser's 32-bit header bound (at most 4294967295), got " +
            std::to_string(g.maxHeaderBytes));
    }
    g.httpIdleTimeoutMs = r.positive("GATEWAY_HTTP_IDLE_TIMEOUT_MS", g.httpIdleTimeoutMs);
    // GATEWAY_HTTP_BIND is loopback only (parseCommon refuses any other address): the peer is always a proxy
    parseTrustedProxies(r, "GATEWAY_TRUSTED_PROXIES", "GATEWAY_HTTP_BIND", true, g.trustedProxies);
    parseClientIpHeader(r, "GATEWAY_CLIENT_IP_HEADER", g.clientIpHeader);
    if (const auto cors = r.optionalString("GATEWAY_CORS_ORIGINS", "a list of http(s)://host[:port] origins"))
    {
        const auto items = splitList(*cors);
        if (!items)
        {
            r.problem("GATEWAY_CORS_ORIGINS must be a comma-separated list with no empty item");
        }
        else
        {
            for (const std::string &o : *items)
            {
                if ("*" == o)
                {
                    r.problem("GATEWAY_CORS_ORIGINS: '*' is refused: list each origin explicitly");
                }
                else if (!isOrigin(o))
                {
                    r.problem("GATEWAY_CORS_ORIGINS: '" + o + "' is not an origin (http(s)://host[:port], no path)");
                }
                else
                {
                    g.corsOrigins.push_back(o);
                }
            }
        }
    }
    g.pgHistoryPool = r.positive("GATEWAY_PG_HISTORY_POOL", g.pgHistoryPool);
    g.pgAuthPool = r.positive("GATEWAY_PG_AUTH_POOL", g.pgAuthPool);
    g.moneyPgUrl = r.optionalString("GATEWAY_MONEY_PG_URL", "postgresql://...", true);
    if (g.moneyPgUrl)
    {
        checkPgUrl(r, "GATEWAY_MONEY_PG_URL", *g.moneyPgUrl);
    }
    g.pgMoneyPool = r.positive("GATEWAY_PG_MONEY_POOL", g.pgMoneyPool);
    g.pgStatementTimeoutMs = r.positive("GATEWAY_PG_STATEMENT_TIMEOUT_MS", g.pgStatementTimeoutMs);
    checkAtMost(r, "GATEWAY_PG_STATEMENT_TIMEOUT_MS", g.pgStatementTimeoutMs, pg::TIMEOUT_MAX_MS, PG_TIMEOUT_WHY);
    g.pgQueue = r.positive("GATEWAY_PG_QUEUE", g.pgQueue);
    g.pgRetryMs = r.positive("GATEWAY_PG_RETRY_MS", g.pgRetryMs);
    g.pgSchemaTimeoutMs = r.positive("GATEWAY_PG_SCHEMA_TIMEOUT_MS", g.pgSchemaTimeoutMs);
    checkAtMost(r, "GATEWAY_PG_SCHEMA_TIMEOUT_MS", g.pgSchemaTimeoutMs, pg::TIMEOUT_MAX_MS, PG_TIMEOUT_WHY);
    if (g.pgSchemaTimeoutMs < g.pgStatementTimeoutMs)
    {
        r.problem("GATEWAY_PG_SCHEMA_TIMEOUT_MS (" + std::to_string(g.pgSchemaTimeoutMs) + ") must be at least "
            "GATEWAY_PG_STATEMENT_TIMEOUT_MS (" + std::to_string(g.pgStatementTimeoutMs) + "): the users schema would get "
            "less time than any other statement");
    }
    g.userRecordDir = r.optionalString("GATEWAY_USER_RECORD_DIR", "an absolute directory path");
    g.userRecordCertificate = r.optionalString("GATEWAY_USER_RECORD_CERTIFICATE", "base64 of a DER certificate");
    if (g.userRecordDir.has_value() != g.userRecordCertificate.has_value())
    {
        r.problem("GATEWAY_USER_RECORD_DIR and GATEWAY_USER_RECORD_CERTIFICATE go together: set both or neither");
    }
    if (g.userRecordDir && '/' != g.userRecordDir->front())
    {
        r.problem("GATEWAY_USER_RECORD_DIR must be an absolute path");
    }
    if (g.userRecordDir && 0 == (g.common.authModes & auth_mode::DEMO))
    {
        r.problem("GATEWAY_USER_RECORD_DIR needs demo in GATEWAY_AUTH_MODES: no other mode keeps users");
    }
    if (g.userRecordCertificate)
    {
        std::string why;
        if (!RecordSeal::parse(*g.userRecordCertificate, why))
        {
            r.problem("GATEWAY_USER_RECORD_CERTIFICATE " + why);
        }
    }
    g.tokenLookupRate = r.rate("GATEWAY_TOKEN_LOOKUP_RATE", "60/min");
    g.tokenLookupBurst = r.positive("GATEWAY_TOKEN_LOOKUP_BURST", g.tokenLookupBurst);
    {
        const std::string key = "GATEWAY_TOKEN_LOOKUP_INFLIGHT";
        const std::int64_t derived = std::max<std::int64_t>(1, g.pgQueue / 2);
        if (r.isSet(key))
        {
            g.tokenLookupInflight = r.positive(key, derived);
        }
        else
        {
            g.tokenLookupInflight = derived;
            r.record(key, std::to_string(derived), "default");
        }
        if (0 != (g.common.authModes & auth_mode::DEMO) && g.tokenLookupInflight >= g.pgQueue)
        {
            r.problem(key + " (" + std::to_string(g.tokenLookupInflight) + ") must be below GATEWAY_PG_QUEUE (" +
                std::to_string(g.pgQueue) + "): the rest of the queue is kept for login, register and logout");
        }
    }
    g.historyLimitDefault = r.positive("GATEWAY_HISTORY_LIMIT_DEFAULT", g.historyLimitDefault);
    g.historyLimitMax = r.positive("GATEWAY_HISTORY_LIMIT_MAX", g.historyLimitMax);
    g.historyRetryAfterMs = r.positive("GATEWAY_HISTORY_RETRY_AFTER_MS", g.historyRetryAfterMs);
    g.historyBusyRetryAfterMs = r.positive("GATEWAY_HISTORY_BUSY_RETRY_AFTER_MS", g.historyBusyRetryAfterMs);
    g.historyLagRetryAfterMs = r.positive("GATEWAY_HISTORY_LAG_RETRY_AFTER_MS", g.historyLagRetryAfterMs);
    g.historyStaleMs = r.positive("GATEWAY_HISTORY_STALE_MS", g.historyStaleMs);
    {
        // 0 is the default and means off: the reader's positive() refuses it, so "0" is read here
        const std::string key = "GATEWAY_HISTORY_MAX_AGE_MS";
        const std::optional<std::string> v = r.raw(key);
        if (v && "0" == *v)
        {
            g.historyMaxAgeMs = 0;
            r.record(key, "0", "set");
        }
        else if (!v)
        {
            g.historyMaxAgeMs = 0;
            r.record(key, "0", "default");
        }
        else
        {
            g.historyMaxAgeMs = r.positive(key, 0);
        }
        if (g.historyMaxAgeMs > 0 && g.historyMaxAgeMs <= g.historyStaleMs)
        {
            r.problem(key + " (" + std::to_string(g.historyMaxAgeMs) + ") must be above GATEWAY_HISTORY_STALE_MS (" +
                std::to_string(g.historyStaleMs) + ") when set: history would be refused before it is ever labelled "
                "stale");
        }
    }
    g.historyProbeMs = r.positive("GATEWAY_HISTORY_PROBE_MS", g.historyProbeMs);
    if (g.historyStaleMs <= 1000)
    {
        g.warnings.push_back("GATEWAY_HISTORY_STALE_MS (" + std::to_string(g.historyStaleMs) + ") is not above the "
            "history projector's default head probe cadence (1000 ms): fresh history can read stale between two beats");
    }
    if (g.historyLimitDefault > g.historyLimitMax)
    {
        r.problem("GATEWAY_HISTORY_LIMIT_DEFAULT (" + std::to_string(g.historyLimitDefault) +
            ") must not exceed GATEWAY_HISTORY_LIMIT_MAX (" + std::to_string(g.historyLimitMax) + ")");
    }
    const char *capForm = g.fundedDemo ? "a list of assetId:CODE:manual:registration:simulator" :
        (g.manualDemoTransfers ? "a list of assetId:CODE:amount" : "a list of assetId:amount");
    if (const auto caps = r.optionalString("GATEWAY_FAUCET_MAX_AMOUNT", capForm))
    {
        const auto items = splitList(*caps);
        std::set<std::int64_t> seen;
        std::set<std::string> codes;
        if (!items)
        {
            r.problem("GATEWAY_FAUCET_MAX_AMOUNT must be a comma-separated list with no empty item");
        }
        else
        {
            for (const std::string &item : *items)
            {
                const std::size_t colon = item.find(':');
                FaucetCap cap;
                // asset 0 is a real asset id (the core accepts it), so the id is 0 or a positive decimal
                const std::string assetText = std::string::npos == colon ? std::string() : item.substr(0, colon);
                const bool assetOk = "0" == assetText || parsePositiveDecimal(assetText, cap.assetId);
                std::size_t last = colon;
                if (g.namedDemoAssets())
                {
                    last = item.find(':', colon + 1);
                    if (last == std::string::npos || !assetOk || assetText != std::to_string(cap.assetId) || cap.assetId >= DEMO_ASSET_ID_END)
                    {
                        r.problem("demo caps require a named asset with assetId in 0..999");
                        continue;
                    }
                    cap.code = item.substr(colon + 1, last - colon - 1);
                    if (cap.code.empty() || cap.code.size() > 8 ||
                        cap.code.find_first_not_of("ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789") != std::string::npos ||
                        !codes.insert(cap.code).second)
                    {
                        r.problem("demo caps require unique asset codes of 1..8 uppercase letters or digits");
                        continue;
                    }
                }
                if (g.fundedDemo)
                {
                    const auto signup = item.find(':', last + 1);
                    const auto bot = signup == std::string::npos ? std::string::npos : item.find(':', signup + 1);
                    if (bot == std::string::npos)
                    {
                        r.problem("funded demo mode requires assetId:CODE:manual:registration:simulator");
                        continue;
                    }
                    const auto amount = [](const std::string &s) -> std::int64_t {
                        if (s == "0")
                        {
                            return 0;
                        }
                        const auto units = rest::parseMoney(s);
                        return units && *units > 0 && rest::formatMoney(*units) == s ? *units : -1;
                    };
                    cap.amount = item.substr(last + 1, signup - last - 1);
                    const auto manual = amount(cap.amount);
                    cap.registrationUnits = amount(item.substr(signup + 1, bot - signup - 1));
                    cap.simulatorUnits = amount(item.substr(bot + 1));
                    if (manual < 0 || cap.registrationUnits < 0 || cap.simulatorUnits < 0 ||
                        (!manual && !cap.registrationUnits && !cap.simulatorUnits) || !seen.insert(cap.assetId).second)
                    {
                        r.problem("funded demo mode needs distinct assets with canonical nonnegative amounts and at least one positive amount per asset");
                        continue;
                    }
                    g.faucetMaxAmount.push_back(cap);
                    continue;
                }
                if (std::string::npos == colon || !assetOk || cap.assetId > 2147483647 ||
                    !isDecimalAmount(item.substr(last + 1)))
                {
                    if (g.manualDemoTransfers)
                    {
                        r.problem("GATEWAY_FAUCET_MAX_AMOUNT requires assetId:CODE:amount for manual demo transfers");
                        continue;
                    }
                    r.problem("GATEWAY_FAUCET_MAX_AMOUNT: '" + item + "' is not assetId:amount (an asset id from 0 to "
                        "2147483647 and a positive decimal amount, at most 8 fraction digits)");
                    continue;
                }
                cap.amount = item.substr(last + 1);
                // the REST layer reads the cap with the money parser; an amount it refuses (above INT64_MAX in units)
                // is refused here, so every cap that passes this reader is one the faucet route enforces
                const auto units = rest::parseMoney(cap.amount);
                if (!units || *units <= 0 || (g.manualDemoTransfers && rest::formatMoney(*units) != cap.amount))
                {
                    r.problem("GATEWAY_FAUCET_MAX_AMOUNT: asset " + std::to_string(cap.assetId) + " amount '" +
                        cap.amount + "' is out of range (at most 92233720368.54775807)");
                    continue;
                }
                if (!seen.insert(cap.assetId).second)
                {
                    r.problem("GATEWAY_FAUCET_MAX_AMOUNT: asset " + std::to_string(cap.assetId) + " is listed twice");
                    continue;
                }
                g.faucetMaxAmount.push_back(cap);
            }
        }
    }
    else if (g.allowTreasuryLane)
    {
        r.problem("an enabled GATEWAY_ALLOW_TREASURY_LANE needs GATEWAY_FAUCET_MAX_AMOUNT (the lane's caps live in this process)");
    }
    g.faucetRate = r.rate("GATEWAY_FAUCET_RATE", "1/s");
    g.faucetBurst = r.positive("GATEWAY_FAUCET_BURST", std::max<std::int64_t>(1, g.faucetRate.count));

    r.refuseUnknown({ "GATEWAY_" });
    checkPgEnvironment(r, env);
    out.errors = r.errors();
    out.records = r.records();
    out.known = r.known();
    return out;
}

std::optional<std::vector<NodeEndpoint>> parseNodeEndpoints(const std::string &text, std::string &error)
{
    const std::optional<std::vector<std::string>> items = splitList(text);
    if (!items)
    {
        error = "expected <memberId>@<host>:<port>[,...], got an empty item in '" + text + "'";
        return std::nullopt;
    }
    std::vector<NodeEndpoint> out;
    for (const std::string &item : *items)
    {
        const std::size_t at = item.find('@');
        const std::size_t colon = item.rfind(':');
        NodeEndpoint n;
        std::int64_t port = 0;
        const bool idZero = at == 1 && '0' == item[0];
        if (at == std::string::npos || colon == std::string::npos || colon < at + 2 ||
            !(idZero || parsePositiveDecimal(item.substr(0, at), n.memberId)) ||
            !parsePositiveDecimal(item.substr(colon + 1), port) || port > 65535)
        {
            error = "expected <memberId>@<host>:<port>[,...] (memberId >= 0, port 1..65535), got '" + item + "'";
            return std::nullopt;
        }
        n.host = item.substr(at + 1, colon - at - 1);
        // an IPv6 literal is written in brackets ([::1]:9090); the host is the address without them. A bare colon in
        // the host could be part of the address or the port separator, so it is refused, as is a stray bracket.
        if ('[' == n.host.front())
        {
            if (n.host.size() < 3 || ']' != n.host.back())
            {
                error = "expected [<IPv6 address>] in brackets, got '" + item + "'";
                return std::nullopt;
            }
            n.host = n.host.substr(1, n.host.size() - 2);
        }
        if (n.host.find_first_of("[]") != std::string::npos ||
            ('[' != item[at + 1] && n.host.find(':') != std::string::npos))
        {
            error = "an IPv6 host is written in brackets (<memberId>@[<address>]:<port>), got '" + item + "'";
            return std::nullopt;
        }
        n.port = static_cast<std::uint16_t>(port);
        for (const NodeEndpoint &o : out)
        {
            if (o.memberId == n.memberId)
            {
                error = "member id " + std::to_string(n.memberId) + " named twice (one row per node)";
                return std::nullopt;
            }
        }
        out.push_back(std::move(n));
    }
    return out;
}

std::optional<std::map<std::int64_t, NodeMachine>> parseNodeMachines(const std::string &text, std::string &error)
{
    constexpr std::int64_t MAX_VCPU = 4096;
    constexpr std::int64_t MAX_MEMORY_MIB = 67'108'864;
    constexpr std::size_t MAX_NAME = 63;
    static const std::string FORM = "expected <memberId>@<type>;<vcpu>;<memoryMiB>;<zone>[,...]";
    const std::optional<std::vector<std::string>> items = splitList(text);
    if (!items)
    {
        error = FORM + ", got an empty item in '" + text + "'";
        return std::nullopt;
    }
    // an empty part is unknown (nullopt); false = a part that is neither empty nor valid
    const auto name = [](const std::string &part, std::optional<std::string> &out) {
        if (part.empty())
        {
            return true;
        }
        if (part.size() > MAX_NAME ||
            part.find_first_not_of("ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789._-") != std::string::npos)
        {
            return false;
        }
        out = part;
        return true;
    };
    const auto count = [](const std::string &part, std::int64_t max, std::optional<std::int64_t> &out) {
        if (part.empty())
        {
            return true;
        }
        std::int64_t v = 0;
        if (!parsePositiveDecimal(part, v) || v > max)
        {
            return false;
        }
        out = v;
        return true;
    };
    std::map<std::int64_t, NodeMachine> out;
    for (const std::string &item : *items)
    {
        const std::size_t at = item.find('@');
        std::int64_t memberId = 0;
        const bool idZero = at == 1 && '0' == item[0];
        if (at == std::string::npos || !(idZero || parsePositiveDecimal(item.substr(0, at), memberId)))
        {
            error = FORM + " (memberId >= 0), got '" + item + "'";
            return std::nullopt;
        }
        std::vector<std::string> parts;
        for (std::size_t start = at + 1;;)
        {
            const std::size_t semicolon = item.find(';', start);
            if (semicolon == std::string::npos)
            {
                parts.push_back(item.substr(start));
                break;
            }
            parts.push_back(item.substr(start, semicolon - start));
            start = semicolon + 1;
        }
        if (4 != parts.size())
        {
            error = FORM + " (always three semicolons, an unknown part left empty), got '" + item + "'";
            return std::nullopt;
        }
        NodeMachine m;
        if (!name(parts[0], m.type) || !count(parts[1], MAX_VCPU, m.vcpu) ||
            !count(parts[2], MAX_MEMORY_MIB, m.memoryMiB) || !name(parts[3], m.zone))
        {
            error = FORM + " (type and zone 1 to 63 of [A-Za-z0-9._-], vcpu 1..4096, memoryMiB 1..67108864), got '" + item +
                "'";
            return std::nullopt;
        }
        if (!m.type && !m.vcpu && !m.memoryMiB && !m.zone)
        {
            error = "no part is known in '" + item + "' (leave the node out)";
            return std::nullopt;
        }
        if (!out.emplace(memberId, std::move(m)).second)
        {
            error = "member id " + std::to_string(memberId) + " named twice (one machine per node)";
            return std::nullopt;
        }
    }
    return out;
}

ParseResult<StreamSettings> parseStreamSettings(const Environment &env, const rt::DirProbe &probe)
{
    ParseResult<StreamSettings> out;
    SettingsReader r(env);
    StreamSettings &s = out.settings;
    parseCommon(r, Role::STREAM, probe, s.common);
    s.balanceStream = 0 == r.choice("STREAM_BALANCE_STREAM", { "on", "off" }, 0);
    s.eventWindow = r.positive("STREAM_EVENT_WINDOW", s.eventWindow);
    s.replayPage = r.positive("STREAM_REPLAY_PAGE", s.replayPage);
    s.gapBufferEvents = r.positive("STREAM_GAP_BUFFER_EVENTS", s.gapBufferEvents);
    s.queryRate = r.rate("STREAM_QUERY_RATE", "50/s");
    s.queryBurst = r.positive("STREAM_QUERY_BURST", s.queryBurst);
    s.userLingerMs = r.positive("STREAM_USER_LINGER_MS", s.userLingerMs);
    s.headProbeMs = r.positive("STREAM_HEAD_PROBE_MS", s.headProbeMs);
    s.readyStaleMs = r.positive("STREAM_READY_STALE_MS", s.readyStaleMs);
    s.heartbeatMs = r.positive("STREAM_HEARTBEAT_MS", s.heartbeatMs);
    s.wsQueueMessages = r.positive("STREAM_WS_QUEUE_MESSAGES", s.wsQueueMessages);
    s.wsQueueBytes = r.positive("STREAM_WS_QUEUE_BYTES", s.wsQueueBytes);
    s.wsQueueTotalBytes = r.positive("STREAM_WS_QUEUE_TOTAL_BYTES", s.wsQueueTotalBytes);
    if (s.wsQueueTotalBytes < s.wsQueueBytes)
    {
        r.problem("STREAM_WS_QUEUE_TOTAL_BYTES (" + std::to_string(s.wsQueueTotalBytes) + ") must not be below "
            "STREAM_WS_QUEUE_BYTES (" + std::to_string(s.wsQueueBytes) + "): one connection could never reach its own bound");
    }
    s.tokenLookupRate = r.rate("STREAM_TOKEN_LOOKUP_RATE", "60/min");
    s.tokenLookupBurst = r.positive("STREAM_TOKEN_LOOKUP_BURST", s.tokenLookupBurst);
    // STREAM_WS_BIND is loopback only (parseCommon refuses any other address): the peer is always a proxy
    parseTrustedProxies(r, "STREAM_TRUSTED_PROXIES", "STREAM_WS_BIND", true, s.trustedProxies);
    parseClientIpHeader(r, "STREAM_CLIENT_IP_HEADER", s.clientIpHeader);
    s.maxPendingHeaders = r.positive("STREAM_MAX_PENDING_HEADERS", s.maxPendingHeaders);
    s.sourceMaxConnections = r.positive("STREAM_SOURCE_MAX_CONNECTIONS", s.sourceMaxConnections);
    s.sourceMaxPendingConnections = r.positive("STREAM_SOURCE_MAX_PENDING", s.sourceMaxPendingConnections);
    s.sourceV6PrefixBits = r.positive("STREAM_SOURCE_IPV6_PREFIX", s.sourceV6PrefixBits);
    s.userMaxConnections = r.positive("STREAM_USER_MAX_CONNECTIONS", s.userMaxConnections);
    s.anonMaxConnections = r.positive("STREAM_ANON_MAX_CONNECTIONS", s.anonMaxConnections);
    s.anonQueueMessages = r.positive("STREAM_ANON_WS_QUEUE_MESSAGES", s.anonQueueMessages);
    s.anonQueueBytes = r.positive("STREAM_ANON_WS_QUEUE_BYTES", s.anonQueueBytes);
    s.wsAuthTimeoutMs = r.positive("STREAM_WS_AUTH_TIMEOUT_MS", s.wsAuthTimeoutMs);
    s.wsPingMs = r.positive("STREAM_WS_PING_MS", s.wsPingMs);
    s.wsIdleMs = r.positive("STREAM_WS_IDLE_MS", s.wsIdleMs);
    s.pgAuthPool = r.positive("STREAM_PG_AUTH_POOL", s.pgAuthPool);
    s.requestTimeoutMs = r.positive("STREAM_REQUEST_TIMEOUT_MS", s.requestTimeoutMs);
    s.wsMaxMessageBytes = r.positive("STREAM_WS_MAX_MESSAGE_BYTES", s.wsMaxMessageBytes);
    s.pgQueue = r.positive("STREAM_PG_QUEUE", s.pgQueue);
    s.pgStatementTimeoutMs = r.positive("STREAM_PG_STATEMENT_TIMEOUT_MS", s.pgStatementTimeoutMs);
    checkAtMost(r, "STREAM_PG_STATEMENT_TIMEOUT_MS", s.pgStatementTimeoutMs, pg::TIMEOUT_MAX_MS, PG_TIMEOUT_WHY);
    s.pgRetryMs = r.positive("STREAM_PG_RETRY_MS", s.pgRetryMs);
    if (s.readyStaleMs <= s.headProbeMs)
    {
        // /ready counts the head probe stale after STREAM_READY_STALE_MS; at or below the probe interval a healthy
        // process would flap not ready between two probes
        r.problem("STREAM_READY_STALE_MS (" + std::to_string(s.readyStaleMs) + ") must be above "
            "STREAM_HEAD_PROBE_MS (" + std::to_string(s.headProbeMs) + ")");
    }
    if (s.maxPendingHeaders >= s.common.maxConnections)
    {
        // sockets that sent no request head yet hold a share of the connections, never all of them
        r.problem("STREAM_MAX_PENDING_HEADERS (" + std::to_string(s.maxPendingHeaders) + ") must be below "
            "STREAM_MAX_CONNECTIONS (" + std::to_string(s.common.maxConnections) + ")");
    }
    if (s.sourceMaxConnections >= s.common.maxConnections)
    {
        r.problem("STREAM_SOURCE_MAX_CONNECTIONS (" + std::to_string(s.sourceMaxConnections) + ") must be below "
            "STREAM_MAX_CONNECTIONS (" + std::to_string(s.common.maxConnections) + ")");
    }
    if (s.sourceMaxPendingConnections >= s.sourceMaxConnections)
    {
        r.problem("STREAM_SOURCE_MAX_PENDING (" + std::to_string(s.sourceMaxPendingConnections) + ") must be below "
            "STREAM_SOURCE_MAX_CONNECTIONS (" + std::to_string(s.sourceMaxConnections) + ")");
    }
    if (s.sourceV6PrefixBits > 128)
    {
        r.problem("STREAM_SOURCE_IPV6_PREFIX is a prefix length of an IPv6 address (1 to 128), got " +
            std::to_string(s.sourceV6PrefixBits));
    }
    if (s.userMaxConnections >= s.common.maxConnections)
    {
        r.problem("STREAM_USER_MAX_CONNECTIONS (" + std::to_string(s.userMaxConnections) + ") must be below "
            "STREAM_MAX_CONNECTIONS (" + std::to_string(s.common.maxConnections) + ")");
    }
    if (s.anonMaxConnections >= s.common.maxConnections)
    {
        // anonymous viewers hold a share of the connections, never all of them: signed-in users keep the rest
        r.problem("STREAM_ANON_MAX_CONNECTIONS (" + std::to_string(s.anonMaxConnections) + ") must be below "
            "STREAM_MAX_CONNECTIONS (" + std::to_string(s.common.maxConnections) + ")");
    }
    if (s.wsPingMs >= s.wsIdleMs)
    {
        // a quiet client answers the ping with a pong; at or above the idle bound it is closed before it is asked
        r.problem("STREAM_WS_PING_MS (" + std::to_string(s.wsPingMs) + ") must be below STREAM_WS_IDLE_MS (" +
            std::to_string(s.wsIdleMs) + ")");
    }
    if (r.isSet("STREAM_WS_SEND_BUFFER_BYTES"))
    {
        s.wsSendBufferBytes = r.positive("STREAM_WS_SEND_BUFFER_BYTES", 0);
    }
    else
    {
        r.record("STREAM_WS_SEND_BUFFER_BYTES", "os", "default");
    }

    struct NodeKeys
    {
        std::string endpoints;
        std::string machines;
        std::vector<NodeEndpoint> *target;
    };
    for (const NodeKeys &k : { NodeKeys{ "STREAM_CORE_NODE_ENDPOINTS", "STREAM_CORE_NODE_MACHINES", &s.coreNodeEndpoints },
             NodeKeys{ "STREAM_ME_NODE_ENDPOINTS", "STREAM_ME_NODE_MACHINES", &s.meNodeEndpoints } })
    {
        // unset: no node of that engine is polled (recorded "(unset)")
        const std::optional<std::string> text = r.optionalString(k.endpoints, "<memberId>@<host>:<port>[,...]");
        std::string error;
        bool endpointsRead = !r.isSet(k.endpoints);
        if (text)
        {
            std::optional<std::vector<NodeEndpoint>> nodes = parseNodeEndpoints(*text, error);
            if (nodes)
            {
                *k.target = std::move(*nodes);
                endpointsRead = true;
            }
            else
            {
                r.problem(k.endpoints + ": " + error);
            }
        }
        const std::optional<std::string> machinesText =
            r.optionalString(k.machines, "<memberId>@<type>;<vcpu>;<memoryMiB>;<zone>[,...]");
        if (!machinesText)
        {
            continue;
        }
        const std::optional<std::map<std::int64_t, NodeMachine>> machines = parseNodeMachines(*machinesText, error);
        if (!machines)
        {
            r.problem(k.machines + ": " + error);
            continue;
        }
        if (!endpointsRead)
        {
            continue; // the endpoint list is the problem already reported; there are no member ids to check against
        }
        for (const auto &[memberId, machine] : *machines)
        {
            const auto node = std::find_if(k.target->begin(), k.target->end(),
                [id = memberId](const NodeEndpoint &n) { return n.memberId == id; });
            if (node == k.target->end())
            {
                r.problem(k.machines + ": member id " + std::to_string(memberId) + " is not in " + k.endpoints);
                break;
            }
            node->machine = machine;
        }
    }
    s.enginePollMs = r.positive("STREAM_ENGINE_POLL_MS", s.enginePollMs);
    s.enginePollTimeoutMs = r.positive("STREAM_ENGINE_POLL_TIMEOUT_MS", s.enginePollTimeoutMs);
    s.engineFrameMinMs = r.positive("STREAM_ENGINE_FRAME_MIN_MS", s.engineFrameMinMs);
    s.engineMaxBodyBytes = r.positive("STREAM_ENGINE_MAX_BODY_BYTES", s.engineMaxBodyBytes);
    if (s.enginePollTimeoutMs >= s.enginePollMs)
    {
        // a round (name lookups included) ends by the timeout; at or above the interval rounds run back to back and
        // the stated request rate no longer holds
        r.problem("STREAM_ENGINE_POLL_TIMEOUT_MS (" + std::to_string(s.enginePollTimeoutMs) +
            ") must be below STREAM_ENGINE_POLL_MS (" + std::to_string(s.enginePollMs) + ")");
    }

    // the GATEWAY_ names oe-stream reads (the auth keys both binaries share) and nothing else: an oe-gateway setting in
    // oe-stream's environment would be ignored here, so it is refused
    r.refuseUnknown({ "STREAM_", "GATEWAY_" });
    checkPgEnvironment(r, env);
    out.errors = r.errors();
    out.records = r.records();
    out.known = r.known();
    return out;
}

}}
