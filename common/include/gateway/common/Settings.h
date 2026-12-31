#ifndef GATEWAY_COMMON_SETTINGS_H
#define GATEWAY_COMMON_SETTINGS_H

#include <cstdint>
#include <map>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "cluster_tools/client/ClientSettings.h"
#include "cluster_tools/client/Credentials.h"
#include "cluster_tools/runtime/DirProbe.h"
#include "cluster_tools/runtime/IdleMode.h"

#include "gateway/common/Environment.h"
#include "gateway/common/SettingsReader.h"

// The settings of oe-gateway and oe-stream: one parser per binary over one shared part, read from the environment
// with the rules of SettingsReader. Every problem is found in one pass; the binary prints them all and exits 78
// before anything starts (no bind, no driver, no Aeron object).
//
// Shared part, <P> = GATEWAY or STREAM:
//   <P>_DRIVER_MODE        required: embedded (dev and demo: the C media driver in this process) or external (prod: the
//                          host aeronmd). No default.
//   AERON_DIR              external only, required there and refused with embedded: an absolute path that is a
//                          directory or does not exist yet (no driver yet: the connect waits the driver timeout, 70).
//   <P>_DRIVER_DIR         embedded only, required there and refused with external: an absolute, existing, writable
//                          directory, the parent of <dir>/oe-gateway-<id> (or oe-stream-<id>) and its .lock file.
//   <P>_DRIVER_TIMEOUT_MS  10000: the connect wait, the CnC liveness check and the client-conductor heartbeat bound;
//                          the cluster-tools rule applies (3000..60000: the floor spans two driver heartbeats).
//   <P>_CORE_INGRESS       required: the core members, id=host:port,...
//   <P>_CORE_INGRESS_CHANNEL   required: a full aeron:udp URI naming term-length and mtu.
//   <P>_CORE_RESPONSE_CHANNEL  required: a full aeron:udp URI naming endpoint, term-length and mtu.
//                          In both, mtu is a decimal multiple of 32 in 32..65504 and term-length a power of two in
//                          64k..1g (optional k, m or g suffix, either case).
//   CORE_AUTH_CREDENTIAL   required: keyId:GATEWAY:secretHex (a GATEWAY key; another class is refused).
//   <P>_INSTANCE_ID        required: a positive int64; the registration identity and the embedded dir suffix.
//   GATEWAY_HTTP_BIND / STREAM_WS_BIND, <P>_ADMIN_BIND   required host:port; the plaintext public backend bind is a
//                          loopback address for a same-host TLS terminator, and the admin bind is an IPv4 address and
//                          never the public bind.
//   <P>_IDLE               busy_spin | backoff | sleep, unset = backoff (cluster-tools IdleMode.h, one vocabulary for
//                          the stack): the duty thread's idle policy and the embedded driver's agents. backoff = spin
//                          100, yield 100, park 100 us (FORWARDER_IDLE), the driver at Aeron's default; sleep = park
//                          1 ms after an iteration without work, no spin, no yield, the driver's agents sleep 1 ms;
//                          busy_spin = never yield or sleep (a CPU pause hint), the driver's agents spin. Any other
//                          value, an empty one included, refuses the start (78); there is no `busy`.
//   <P>_IO_THREADS 2, <P>_COMMAND_RING 4096, <P>_MAX_CONNECTIONS 2000,
//   <P>_DUTY_WATCHDOG_MS 5000 (duty heartbeat bound: /health 503 and exit 70), <P>_STOP_TIMEOUT_MS 2000 (every join
//   and close on the stop path), <P>_STATUS_INTERVAL_MS 100 (the duty thread's Status publish interval),
//   <P>_EMBEDDED_RETRY_MS 1000 (embedded only, refused with external: the retry spacing of a start starved of storage).
//   <P>_RECONNECT_DELAY_MS 1000 (a core session the cluster closed, or a connect cycle that failed, is replaced after
//   this), <P>_REGISTER_RESEND_MS 5000 (a RegisterSession whose AdminAck did not arrive is sent again after this).
//   <P>_AUTH_MODES         required: a list of demo, api-key, jwt, dev (no repeats). dev needs GATEWAY_ALLOW_DEV_AUTH=1;
//                          api-key needs GATEWAY_API_KEYS_FILE; jwt needs GATEWAY_JWT_SECRET_FILE; demo needs
//                          GATEWAY_PG_URL. Those four and GATEWAY_TOKEN_CACHE_TTL_MS / _STALE_MS are read by both
//                          binaries under their GATEWAY_ names.
// The per-binary settings are listed in Settings.cpp next to their parsers.

namespace openexchange { namespace gateway {

enum class Role : std::uint8_t
{
    GATEWAY,  // oe-gateway
    STREAM,   // oe-stream
    PROJECTOR, // oe-projector (projector/ProjectorSettings.h)
    MARKETDATA // oe-marketdata (marketdata/MarketDataSettings.h)
};

enum class DriverMode : std::uint8_t
{
    UNSET,
    EMBEDDED,
    EXTERNAL
};
const char *driverModeName(DriverMode mode) noexcept;

// The idle mode is cluster-tools' (busy_spin, backoff, sleep): one vocabulary, one parser.
using IdleMode = cluster_tools::runtime::IdleMode;

namespace auth_mode {
inline constexpr unsigned DEMO = 1u;
inline constexpr unsigned API_KEY = 2u;
inline constexpr unsigned JWT = 4u;
inline constexpr unsigned DEV = 8u;
}

// How long a token the users store confirmed is served while the store cannot answer: long enough for a database restart
// or a reconnect, short enough that a token logged out on another gateway soon stops working here.
inline constexpr std::int64_t TOKEN_STALE_DEFAULT_MS = 30'000;
inline constexpr std::int64_t TOKEN_STALE_MAX_MS = 60'000;

struct Bind
{
    std::string host;
    std::uint16_t port = 0;
    std::string text; // as configured
};

struct CommonSettings
{
    DriverMode driverMode = DriverMode::UNSET;
    std::string aeronDir;   // external
    std::string driverDir;  // embedded (the parent dir)
    std::int64_t driverTimeoutMs = 10'000;
    std::string coreIngress;
    std::string ingressChannel;
    std::string responseChannel;
    cluster_tools::client::CoreCredentials credentials;
    std::int64_t instanceId = 0;
    // <P>_ENVIRONMENT_ID: the environment this process serves, named in GET /ready/edge so a check from outside proves
    // which environment answers at a public name ("" when unset: not named).
    std::string environmentId;
    Bind publicBind;
    Bind adminBind;
    std::int64_t ioThreads = 2;
    IdleMode idle = IdleMode::BACKOFF;
    std::int64_t commandRing = 4096;
    std::int64_t maxConnections = 2000;
    std::int64_t dutyWatchdogMs = 5000;
    std::int64_t stopTimeoutMs = 2000;
    std::int64_t statusIntervalMs = 100;  // the duty thread publishes its Status at most this often
    std::int64_t embeddedRetryMs = 1000;  // an embedded start starved of storage is retried this far apart
    std::int64_t reconnectDelayMs = 1000; // a closed or failed core session is replaced after this
    std::int64_t registerResendMs = 5000; // a RegisterSession without its AdminAck is re-sent after this
    unsigned authModes = 0;
    bool allowDevAuth = false;
    std::optional<std::string> apiKeysFile;
    std::optional<std::string> jwtSecretFile;
    std::optional<std::string> pgUrl;
    std::int64_t tokenCacheTtlMs = 5000;
    std::int64_t tokenStaleMs = TOKEN_STALE_DEFAULT_MS;
};

struct FaucetCap
{
    // Manual demo transfers bind the exact installed asset code as well as its ID.
    std::int64_t assetId = 0;
    std::string amount; // decimal text, validated for form and range (rest::parseMoney reads it) by the reader
    std::string code{};
    // In funded demo modes these independent allowances are zero unless
    // explicitly configured. Neither authorizes a manual transfer.
    std::int64_t registrationUnits = 0;
    std::int64_t simulatorUnits = 0;
};

struct GatewaySettings
{
    CommonSettings common;
    std::optional<cluster_tools::client::CoreCredentials> treasuryCredentials;
    bool allowTreasuryLane = false;
    bool manualDemoTransfers = false; // Never fund registration in this mode.
    bool fundedDemo = false;
    bool namedDemoAssets() const noexcept { return manualDemoTransfers || fundedDemo; }
    std::int64_t maxInflight = 4096;
    std::int64_t requestTimeoutMs = 5000;
    std::int64_t maxBodyBytes = 65'536;
    Rate principalRate;
    std::int64_t principalBurst = 100;
    Rate queryRate;
    std::int64_t queryBurst = 200;
    std::int64_t queryMinIntervalMs = 250;
    std::int64_t bulkCancelMax = 200;
    std::int64_t readyStaleMs = 3000;
    std::int64_t readyTimeoutStreak = 5;
    std::int64_t hashThreads = 1;
    std::int64_t hashQueue = 32;
    Rate registerRate;
    std::int64_t registerBurst = 5;
    Rate loginRate;
    std::int64_t loginBurst = 20;
    Rate authSourceRate;
    std::int64_t authSourceBurst = 10;
    // GET /ready/edge per source (a load balancer's health checkers are a handful of sources, each a few a second)
    Rate edgeReadySourceRate{ 10, 1000, "10/s" };
    std::int64_t edgeReadySourceBurst = 20;
    std::int64_t sourceV6PrefixBits = 64; // IPv6 sources share a budget per this prefix
    std::int64_t pbkdf2Iterations = 600'000;
    std::int64_t maxHeaderBytes = 8192;
    std::int64_t httpIdleTimeoutMs = 60'000;
    std::vector<std::string> trustedProxies;
    std::string clientIpHeader = "X-Forwarded-For";
    std::vector<std::string> corsOrigins;
    std::int64_t pgHistoryPool = 4;
    std::int64_t pgAuthPool = 2;
    std::optional<std::string> moneyPgUrl; // the core money database (balance movements); unset: those reads are 503
    std::int64_t pgMoneyPool = 2;
    std::int64_t pgStatementTimeoutMs = 2000;
    std::int64_t pgQueue = 64;
    std::int64_t pgRetryMs = 1000;
    std::int64_t pgSchemaTimeoutMs = 600'000; // one migration of the users schema
    std::optional<std::string> userRecordDir;         // the sealed second copy of the users table; unset: off
    std::optional<std::string> userRecordCertificate; // whom it is sealed for: base64 DER, a key on P-256
    Rate tokenLookupRate;                 // per source: lookups of demo tokens the cache does not hold
    std::int64_t tokenLookupBurst = 20;
    std::int64_t tokenLookupInflight = 0; // in force after parsing: set, or half of pgQueue (at least 1)
    std::int64_t historyLimitDefault = 100;
    std::int64_t historyLimitMax = 1000;
    std::int64_t historyRetryAfterMs = 60'000;   // Retry-After of 503 HISTORY_UNAVAILABLE
    std::int64_t historyBusyRetryAfterMs = 1000; // Retry-After of 503 HISTORY_BUSY
    std::int64_t historyLagRetryAfterMs = 1000;  // Retry-After of 503 HISTORY_UNAVAILABLE: an order not projected yet
    std::int64_t historyStaleMs = 5000;          // asOf.stale above this age
    std::int64_t historyMaxAgeMs = 0;            // 0 = off; above it every history read is 503 HISTORY_UNAVAILABLE
    std::int64_t historyProbeMs = 5000;          // the /health history probe's cadence
    std::vector<FaucetCap> faucetMaxAmount;
    Rate faucetRate;
    std::int64_t faucetBurst = 1;                // GATEWAY_FAUCET_BURST; default: one period's count of the rate
    std::vector<std::string> warnings;           // boot WARN lines (a setting accepted but not recommended)
};

// The machine a node runs on, as configured (nothing measures it). A part that was left empty is nullopt; at least one
// is known.
struct NodeMachine
{
    std::optional<std::string> type;
    std::optional<std::int64_t> vcpu;
    std::optional<std::int64_t> memoryMiB;
    std::optional<std::string> zone;
};

// One cluster node's own probe endpoint (cluster-kit NodeEndpoint: /health, /ready, /metrics), as configured.
struct NodeEndpoint
{
    std::int64_t memberId = 0;
    std::string host;
    std::uint16_t port = 0;
    std::optional<NodeMachine> machine{}; // from STREAM_*_NODE_MACHINES; nullopt = not configured
};

// "<memberId>@<host>:<port>[,...]" -> the list, or nullopt with `error`. Member ids are distinct (one row per node). An
// IPv6 host is written in brackets ("0@[fd00::1]:9090"); `host` holds the address without them.
std::optional<std::vector<NodeEndpoint>> parseNodeEndpoints(const std::string &text, std::string &error);

// "<memberId>@<type>;<vcpu>;<memoryMiB>;<zone>[,...]" -> member id to machine, or nullopt with `error`. A part may be
// empty (unknown), not all four. Member ids are distinct.
std::optional<std::map<std::int64_t, NodeMachine>> parseNodeMachines(const std::string &text, std::string &error);

struct StreamSettings
{
    CommonSettings common;
    bool balanceStream = true;
    std::int64_t eventWindow = 65'536;
    std::int64_t replayPage = 1024;
    std::int64_t gapBufferEvents = 65'536;
    Rate queryRate;
    std::int64_t queryBurst = 10; // below the rate, so a storm second stays within 1.2x the rate
    std::int64_t userLingerMs = 30'000;
    std::int64_t headProbeMs = 5000;
    std::int64_t readyStaleMs = 15'000;
    std::int64_t heartbeatMs = 5000;
    std::int64_t wsQueueMessages = 2048;
    std::int64_t wsQueueBytes = 2'097'152;
    std::int64_t wsQueueTotalBytes = 67'108'864; // every connection's queue together, not below wsQueueBytes
    Rate tokenLookupRate;                 // per source: lookups of demo tokens the cache does not hold
    std::int64_t tokenLookupBurst = 20;
    std::vector<std::string> trustedProxies;
    std::string clientIpHeader = "X-Forwarded-For";
    // sockets that have not delivered their request head yet, all sources together, below <P>_MAX_CONNECTIONS
    std::int64_t maxPendingHeaders = 256;
    std::int64_t sourceMaxConnections = 64; // connections from one client source, below <P>_MAX_CONNECTIONS
    std::int64_t sourceMaxPendingConnections = 8; // pre-auth connections from one source, below sourceMaxConnections
    std::int64_t sourceV6PrefixBits = 64; // IPv6 sources share connection quotas and lookup budgets per this prefix
    std::int64_t userMaxConnections = 8; // established connections for one authenticated user, below <P>_MAX_CONNECTIONS
    std::int64_t anonMaxConnections = 500;  // anonymous (engine status only) connections, below <P>_MAX_CONNECTIONS
    std::int64_t anonQueueMessages = 8;     // an anonymous connection's outbound bound
    std::int64_t anonQueueBytes = 65'536;
    std::int64_t wsAuthTimeoutMs = 5000;
    std::int64_t wsPingMs = 15'000;
    std::int64_t wsIdleMs = 60'000;
    std::int64_t pgAuthPool = 1;
    std::int64_t requestTimeoutMs = 5000;   // one core query's deadline
    std::int64_t wsMaxMessageBytes = 65'536; // a client frame above it closes the connection
    std::int64_t pgQueue = 64;
    std::int64_t pgStatementTimeoutMs = 2000;
    std::int64_t pgRetryMs = 1000;
    std::int64_t wsSendBufferBytes = 0;    // 0 = the OS default (autotuned)
    // the engine status feed: each node's own endpoint, polled over the network (an empty list = that block all null)
    std::vector<NodeEndpoint> coreNodeEndpoints;
    std::vector<NodeEndpoint> meNodeEndpoints;
    std::int64_t enginePollMs = 1000;
    std::int64_t enginePollTimeoutMs = 500;
    std::int64_t engineFrameMinMs = 1000;
    std::int64_t engineMaxBodyBytes = 1'048'576;
};

template<typename S>
struct ParseResult
{
    S settings;
    std::vector<std::string> errors;     // every problem, in reading order
    std::vector<SettingRecord> records;  // every setting in force (boot log and /health)
    std::vector<std::string> known;      // every name the pass read, sorted: what it accepts

    bool ok() const noexcept { return errors.empty(); }
};

ParseResult<GatewaySettings> parseGatewaySettings(const Environment &env,
    const cluster_tools::runtime::DirProbe &probe = cluster_tools::runtime::systemDirProbe());
ParseResult<StreamSettings> parseStreamSettings(const Environment &env,
    const cluster_tools::runtime::DirProbe &probe = cluster_tools::runtime::systemDirProbe());

// The media driver keys of one binary, <prefix>_DRIVER_MODE, AERON_DIR, <prefix>_DRIVER_DIR and
// <prefix>_DRIVER_TIMEOUT_MS, with the rules listed at the top of this file (oe-projector reads them under
// HISTORY_PROJECTOR_).
void parseDriverSettings(SettingsReader &r, const std::string &prefix, const cluster_tools::runtime::DirProbe &probe,
    CommonSettings &c);
// <key> (GATEWAY_IDLE, STREAM_IDLE, HISTORY_PROJECTOR_IDLE, MD_IDLE): exactly busy_spin, backoff or sleep with
// cluster-tools' parseIdleModeSetting; unset = backoff (recorded "default"); any other value is a problem naming the
// key and the three words (the start is refused, 78).
IdleMode readIdleMode(SettingsReader &r, const std::string &key);
// A core session channel (<P>_CORE_INGRESS_CHANNEL, `response` false; <P>_CORE_RESPONSE_CHANNEL, true) with the rules
// the gateway binaries apply: a full aeron:udp URI naming term-length and mtu (and the endpoint of a response channel).
void checkSessionChannel(SettingsReader &r, const std::string &name, const std::string &uri, bool response);
// host:port (IPv6 as [addr]:port); `ipv4Only` for an admin bind. nullopt with `why` (the expected form).
std::optional<Bind> parseBindText(const std::string &text, bool ipv4Only, std::string &why);
// <key>: the trusted proxies, required (no default), the same rule under each process's key (GATEWAY_, STREAM_,
// MD_TRUSTED_PROXIES). Either a list of IP addresses or CIDR blocks, appended to `out` (a peer inside it is a proxy and
// the client is read from the client-IP header), or exactly `none` (`out` stays empty: the TCP peer is the client).
// `none` is refused when `publicLoopback`, the public listener `bindKey` binding a loopback address: such a listener
// is only reached through a same-host proxy, so the peer is never the client. Unset is refused with the setting named.
void parseTrustedProxies(SettingsReader &r, const std::string &key, const std::string &bindKey, bool publicLoopback,
    std::vector<std::string> &out);
// A loopback host as the settings read it: "localhost", 127.0.0.0/8 or ::1.
bool isLoopbackHost(const std::string &host);
// <key>: the client-IP header read behind a trusted proxy (an HTTP header name); unset keeps `out` (the default).
void parseClientIpHeader(SettingsReader &r, const std::string &key, std::string &out);
// <key>: the environment's id, a DNS label (a-z, 0-9, '-', 1 to 63, no '-' at either end); unset leaves `out` "".
void parseEnvironmentId(SettingsReader &r, const std::string &key, std::string &out);

// The cluster session settings these values make (the client's defaults otherwise).
cluster_tools::client::ClientSettings sessionClientSettings(const CommonSettings &settings, const char *processName);

// "aeron:udp?k=v|k=v": the parameters, or nullopt with `error` when the text is not that form.
std::optional<std::vector<std::pair<std::string, std::string>>> channelParams(const std::string &uri, std::string &error);

}}

#endif
