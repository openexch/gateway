// oe-projector T0: its settings (required keys in one pass, defaults recorded and shown, the archive reader's rules
// under HISTORY_PROJECTOR_, the key file, the pairs, misspelt names refused), its readiness conditions and its admin
// rendering (a standby reads not ready and says so). The commands: the command line, where a history can begin, the last
// record of a recording, and when a rebuild is refused.
#include <unistd.h>

#include <algorithm>
#include <cctype>
#include <cstdio>
#include <fstream>
#include <iterator>
#include <map>
#include <set>
#include <string>

#include "Check.h"
#include "gateway/common/Admin.h"
#include "JournalHeads.h"
#include "JournalRecord.h"
#include "ProjectionStore.h"
#include "ProjectorApp.h"
#include "ProjectorSettings.h"

using namespace openexchange::gateway;
namespace rt = cluster_tools::runtime;

namespace {

const std::string SECRET_HEX = "00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff";

rt::DirProbe probe()
{
    rt::DirProbe p;
    p.isDirectory = [](const std::string &d) { return "/run/oe" == d || "/dev/shm/aeron-host" == d; };
    p.isWritable = [](const std::string &d) { return "/run/oe" == d; };
    return p;
}

std::string keyFile(const std::string &name, const std::string &content)
{
    const std::string path = "/tmp/gw-projector-test-" + std::to_string(::getpid()) + "-" + name;
    std::ofstream(path) << content;
    return path;
}

std::map<std::string, std::string> projectorEnv()
{
    return {
        { "HISTORY_PROJECTOR_DRIVER_MODE", "external" },
        { "AERON_DIR", "/dev/shm/aeron-host" },
        { "HISTORY_PROJECTOR_INSTANCE_ID", "3" },
        { "HISTORY_PROJECTOR_ADMIN_BIND", "127.0.0.1:9190" },
        { "HISTORY_PROJECTOR_JOURNAL_ARCHIVES", "10.0.0.2:8010,10.0.0.3:8010,10.0.0.1:8010" },
        { "HISTORY_PROJECTOR_JOURNAL_CONTROL_STREAM", "10" },
        { "HISTORY_PROJECTOR_JOURNAL_STREAM", "4102" },
        { "HISTORY_PROJECTOR_JOURNAL_CHANNEL", "aeron:ipc" },
        { "HISTORY_PROJECTOR_REPLAY_STREAM", "4202" },
        { "HISTORY_PROJECTOR_JOURNAL_MTU", "8192" },
        { "HISTORY_PROJECTOR_LOCAL_HOST", "10.0.0.9" },
        { "HISTORY_PROJECTOR_CLUSTER_MEMBERS", "0=10.0.0.1:9010,1=10.0.0.2:9010,2=10.0.0.3:9010" },
        { "HISTORY_PROJECTOR_CLUSTER_KEY_FILE", keyFile("gateway-key", "9:GATEWAY:" + SECRET_HEX + "\n") },
        { "HISTORY_PROJECTOR_PG_URL", "postgresql://projector:pw@10.0.0.20/history" },
        { "HISTORY_PROJECTOR_JOURNAL_NODE_ENDPOINTS", "10.0.0.2:9306,10.0.0.3:9306,-" },
        { "HISTORY_PROJECTOR_CORE_INGRESS_CHANNEL", "aeron:udp?term-length=4m|mtu=8192" },
        { "HISTORY_PROJECTOR_CORE_RESPONSE_CHANNEL", "aeron:udp?endpoint=10.0.0.9:0|term-length=4m|mtu=8192" },
    };
}

bool has(const std::vector<std::string> &errors, const std::string &needle)
{
    for (const std::string &e : errors)
    {
        if (std::string::npos != e.find(needle))
        {
            return true;
        }
    }
    std::fprintf(stderr, "    missing '%s' in:\n", needle.c_str());
    for (const std::string &e : errors)
    {
        std::fprintf(stderr, "      %s\n", e.c_str());
    }
    return false;
}

const SettingRecord *recordOf(const std::vector<SettingRecord> &records, const std::string &name)
{
    for (const SettingRecord &r : records)
    {
        if (r.name == name)
        {
            return &r;
        }
    }
    return nullptr;
}

// `--describe` (gateway/common/Describe.h): the list is exactly the keys the settings pass reads, whatever the
// environment, each accepted when set; the interfaces are the code's constants.
template<typename Parse>
void checkSettingsList(const std::vector<std::string> &keys, const std::vector<std::map<std::string, std::string>> &envs,
    Parse parse)
{
    CHECK(!keys.empty() && std::is_sorted(keys.begin(), keys.end()) && std::adjacent_find(keys.begin(), keys.end()) == keys.end());
    for (const auto &env : envs)
    {
        const auto p = parse(env);
        std::string got;
        for (const std::string &k : p.known)
        {
            got += " " + k;
        }
        CHECK_MSG(p.known == keys, "the keys read depend on the environment:" + got);
    }
    std::map<std::string, std::string> all;
    for (const std::string &k : keys)
    {
        all[k] = "x";
    }
    for (const std::string &e : parse(all).errors)
    {
        CHECK_MSG(std::string::npos == e.find("is not a setting of this process"), e);
    }
}

}

TEST(projector_describe_lists_its_settings_and_interfaces)
{
    const Description d = projectorDescription();
    CHECK(std::find(d.settings.begin(), d.settings.end(), "HISTORY_PROJECTOR_PG_URL") != d.settings.end());
    CHECK(std::find(d.settings.begin(), d.settings.end(), "AERON_DIR") != d.settings.end());
    auto embedded = projectorEnv();
    embedded["HISTORY_PROJECTOR_DRIVER_MODE"] = "embedded";
    embedded["HISTORY_PROJECTOR_DRIVER_DIR"] = "/run/oe";
    embedded.erase("AERON_DIR");
    checkSettingsList(d.settings, { projectorEnv(), embedded },
        [](const auto &env) { return parseProjectorSettings(MapEnvironment(env), probe()); });
    const std::string json = projectorDescribeJson();
    const std::string v = std::to_string(projector::RECORD_SCHEMA_VERSION);
    CHECK_MSG(std::string::npos != json.find("],\"provides\":{\"projection-db\":" +
        std::to_string(projector::PROJECTION_SCHEMA_VERSION) + "},\"requires\":{\"order-journal\":[" + v + "," + v + "]}}"), json);
    CHECK(1 == projector::PROJECTION_SCHEMA_VERSION && 2 == projector::RECORD_SCHEMA_VERSION);
}

TEST(projector_settings_accepted_with_defaults)
{
    const auto parsed = parseProjectorSettings(MapEnvironment(projectorEnv()), probe());
    CHECK_MSG(parsed.ok(), parsed.errors.empty() ? "" : parsed.errors.front());
    const ProjectorSettings &s = parsed.settings;
    CHECK(DriverMode::EXTERNAL == s.common.driverMode);
    CHECK(3 == s.archive.archives.size());
    CHECK(4102 == s.archive.journalStreamId);
    CHECK(8192 == s.archive.journalMtu);
    CHECK(9 == s.clusterCredentials.keyId);
    CHECK(s.warnings.empty());
    CHECK(10'000 == s.leaseMs && 1000 == s.leasePollMs && 256 == s.batchEvents);
    CHECK(4096 == s.queueEvents && 1000 == s.headProbeMs && 3000 == s.headFreshMs && 5000 == s.readyLagMs);
    CHECK(4096 == s.beatCandidates);
    CHECK(3000 == s.pgStatementTimeoutMs && 1000 == s.pgRetryMs && 10'000 == s.pgIdleInTxTimeoutMs);
    CHECK(5 == s.pgKeepaliveIdleS && 2 == s.pgKeepaliveIntervalS && 3 == s.pgKeepaliveCount);
    CHECK(5000 == s.archiveTimeoutMs && 5000 == s.sourceBehindMs);
    CHECK(1000 == s.sourceBackoffMs && 30'000 == s.sourceBackoffMaxMs && 5000 == s.gapRetryMs);
    CHECK(3000 == s.nodeFreshMs && 3000 == s.nodeFirstRoundMs && 64 == s.sessionMaxInflight);
    CHECK(100 == s.queryRateCount && 1000 == s.queryRatePeriodMs && 200 == s.queryBurst);
    // every setting in force is recorded, defaults included, the URL redacted
    for (const char *name : { "HISTORY_PROJECTOR_LEASE_MS", "HISTORY_PROJECTOR_BATCH_EVENTS", "HISTORY_PROJECTOR_QUEUE_EVENTS",
             "HISTORY_PROJECTOR_PG_IDLE_IN_TX_TIMEOUT_MS", "HISTORY_PROJECTOR_SOURCE_BACKOFF_MAX_MS",
             "HISTORY_PROJECTOR_DUTY_WATCHDOG_MS", "HISTORY_PROJECTOR_DRIVER_TIMEOUT_MS",
             "HISTORY_PROJECTOR_REBUILD_LOCK_TIMEOUT_MS", "HISTORY_PROJECTOR_PG_SCHEMA_TIMEOUT_MS",
             "HISTORY_PROJECTOR_NODE_FRESH_MS",
             "HISTORY_PROJECTOR_NODE_FIRST_ROUND_MS", "HISTORY_PROJECTOR_SESSION_MAX_INFLIGHT",
             "HISTORY_PROJECTOR_QUERY_RATE_COUNT", "HISTORY_PROJECTOR_BEAT_CANDIDATES" })
    {
        const SettingRecord *r = recordOf(parsed.records, name);
        CHECK_MSG(nullptr != r && "default" == r->source, name);
    }
    const SettingRecord *url = recordOf(parsed.records, "HISTORY_PROJECTOR_PG_URL");
    CHECK(nullptr != url && std::string::npos == url->value.find("pw@"));
    const SettingRecord *archives = recordOf(parsed.records, "HISTORY_PROJECTOR_JOURNAL_ARCHIVES");
    CHECK(nullptr != archives && "10.0.0.2:8010,10.0.0.3:8010,10.0.0.1:8010" == archives->value);
}

// HISTORY_PROJECTOR_IDLE: exactly busy_spin, backoff or sleep; unset = backoff; `busy` and any other word refused.
TEST(projector_settings_idle_mode)
{
    const auto unset = parseProjectorSettings(MapEnvironment(projectorEnv()), probe());
    CHECK(unset.ok() && IdleMode::BACKOFF == unset.settings.common.idle);
    const SettingRecord *def = recordOf(unset.records, "HISTORY_PROJECTOR_IDLE");
    CHECK(nullptr != def && "backoff" == def->value && "default" == def->source);
    for (const auto &[word, mode] : std::vector<std::pair<std::string, IdleMode>>{
             { "busy_spin", IdleMode::BUSY_SPIN }, { "backoff", IdleMode::BACKOFF }, { "sleep", IdleMode::SLEEP } })
    {
        auto env = projectorEnv();
        env["HISTORY_PROJECTOR_IDLE"] = word;
        const auto parsed = parseProjectorSettings(MapEnvironment(env), probe());
        CHECK_MSG(parsed.ok(), word + (parsed.errors.empty() ? "" : ": " + parsed.errors.front()));
        CHECK_MSG(mode == parsed.settings.common.idle, word);
        const SettingRecord *rec = recordOf(parsed.records, "HISTORY_PROJECTOR_IDLE");
        CHECK_MSG(nullptr != rec && word == rec->value && "set" == rec->source, word);
    }
    for (const std::string bad : { "busy", "spin", "", "SLEEP" })
    {
        auto env = projectorEnv();
        env["HISTORY_PROJECTOR_IDLE"] = bad;
        const auto parsed = parseProjectorSettings(MapEnvironment(env), probe());
        CHECK_MSG(1 == parsed.errors.size(), "HISTORY_PROJECTOR_IDLE=" + bad);
        CHECK(has(parsed.errors, "HISTORY_PROJECTOR_IDLE must be exactly busy_spin, backoff or sleep (unset = backoff), "
            "got '" + bad + "'"));
    }
}

TEST(projector_settings_required_in_one_pass)
{
    const auto parsed = parseProjectorSettings(MapEnvironment(), probe());
    for (const char *key : { "HISTORY_PROJECTOR_DRIVER_MODE", "HISTORY_PROJECTOR_INSTANCE_ID",
             "HISTORY_PROJECTOR_ADMIN_BIND", "HISTORY_PROJECTOR_JOURNAL_ARCHIVES", "HISTORY_PROJECTOR_JOURNAL_CONTROL_STREAM",
             "HISTORY_PROJECTOR_JOURNAL_STREAM", "HISTORY_PROJECTOR_JOURNAL_CHANNEL", "HISTORY_PROJECTOR_REPLAY_STREAM",
             "HISTORY_PROJECTOR_LOCAL_HOST", "HISTORY_PROJECTOR_JOURNAL_MTU", "HISTORY_PROJECTOR_CLUSTER_MEMBERS",
             "HISTORY_PROJECTOR_CLUSTER_KEY_FILE", "HISTORY_PROJECTOR_PG_URL", "HISTORY_PROJECTOR_JOURNAL_NODE_ENDPOINTS",
             "HISTORY_PROJECTOR_CORE_INGRESS_CHANNEL", "HISTORY_PROJECTOR_CORE_RESPONSE_CHANNEL" })
    {
        CHECK_MSG(has(parsed.errors, std::string(key) + " is required"), key);
    }
}

TEST(projector_settings_refusals)
{
    auto env = projectorEnv();
    env["HISTORY_PROJECTOR_LOCAL_HOST"] = "127.0.0.1";                  // loopback with remote sources
    env["HISTORY_PROJECTOR_JOURNAL_MTU"] = "100";                       // below the record's frame
    env["HISTORY_PROJECTOR_CLUSTER_KEY_FILE"] = keyFile("bridge-key", "9:BRIDGE:" + SECRET_HEX);
    env["HISTORY_PROJECTOR_HEAD_FRESH_MS"] = "1000";                    // not above the probe interval
    env["HISTORY_PROJECTOR_LEASE_POLL_MS"] = "10000";                   // not below the lease
    env["HISTORY_PROJECTOR_SOURCE_BACKOFF_MAX_MS"] = "500";             // below the back-off
    env["HISTORY_PROJECTOR_LEASE_SECONDS"] = "10";                      // misspelt
    env["HISTORY_PROJECTOR_PG_URL"] = "mysql://x";
    env["HISTORY_PROJECTOR_DRIVER_DIR"] = "/run/oe";                    // refused with external
    env["HISTORY_PROJECTOR_BATCH_EVENTS"] = "0";
    const auto parsed = parseProjectorSettings(MapEnvironment(env), probe());
    CHECK(has(parsed.errors, "HISTORY_PROJECTOR_LOCAL_HOST 127.0.0.1 is loopback"));
    CHECK(has(parsed.errors, "HISTORY_PROJECTOR_JOURNAL_MTU must be a multiple of 32 in [272, 65504]"));
    CHECK(has(parsed.errors, "holds a BRIDGE key; the projector's head probe needs GATEWAY"));
    CHECK(has(parsed.errors, "HISTORY_PROJECTOR_HEAD_FRESH_MS (1000) must be above HISTORY_PROJECTOR_HEAD_PROBE_MS"));
    CHECK(has(parsed.errors, "HISTORY_PROJECTOR_LEASE_MS (10000) must be above HISTORY_PROJECTOR_LEASE_POLL_MS (10000)"));
    CHECK(has(parsed.errors, "HISTORY_PROJECTOR_SOURCE_BACKOFF_MAX_MS (500) must be at least"));
    CHECK(has(parsed.errors, "HISTORY_PROJECTOR_LEASE_SECONDS is not a setting of this process"));
    CHECK(has(parsed.errors, "HISTORY_PROJECTOR_PG_URL must be a postgresql://"));
    CHECK(has(parsed.errors, "HISTORY_PROJECTOR_DRIVER_DIR is set but HISTORY_PROJECTOR_DRIVER_MODE=external"));
    CHECK(has(parsed.errors, "HISTORY_PROJECTOR_BATCH_EVENTS must be a positive integer"));
    CHECK(10 == parsed.errors.size());

    auto missing = projectorEnv();
    missing["HISTORY_PROJECTOR_CLUSTER_KEY_FILE"] = "/nonexistent/key";
    const auto noFile = parseProjectorSettings(MapEnvironment(missing), probe());
    CHECK(has(noFile.errors, "HISTORY_PROJECTOR_CLUSTER_KEY_FILE: cannot read /nonexistent/key"));
}

TEST(projector_settings_timeouts_against_the_lease)
{
    // a transaction a stopped writer left open would hold the state row past its lease
    auto env = projectorEnv();
    env["HISTORY_PROJECTOR_LEASE_MS"] = "3000";
    env["HISTORY_PROJECTOR_PG_STATEMENT_TIMEOUT_MS"] = "900";
    env["HISTORY_PROJECTOR_REBUILD_LOCK_TIMEOUT_MS"] = "500";
    // (accepted with a WARN: the fence still holds, only the takeover's bound grows)
    auto parsed = parseProjectorSettings(MapEnvironment(env), probe());
    CHECK_MSG(parsed.ok(), parsed.errors.empty() ? "" : parsed.errors.front());
    CHECK(has(parsed.settings.warnings,
        "HISTORY_PROJECTOR_PG_IDLE_IN_TX_TIMEOUT_MS (10000) is above HISTORY_PROJECTOR_LEASE_MS (3000)"));
    CHECK(1 == parsed.settings.warnings.size());
    env["HISTORY_PROJECTOR_PG_IDLE_IN_TX_TIMEOUT_MS"] = "3000";
    parsed = parseProjectorSettings(MapEnvironment(env), probe());
    CHECK_MSG(parsed.ok(), parsed.errors.empty() ? "" : parsed.errors.front());
    CHECK(parsed.settings.warnings.empty());

    // one slow statement would outlive a renewal: a third of the lease is the renewal interval
    env["HISTORY_PROJECTOR_PG_STATEMENT_TIMEOUT_MS"] = "1000";
    parsed = parseProjectorSettings(MapEnvironment(env), probe());
    CHECK(has(parsed.errors, "HISTORY_PROJECTOR_PG_STATEMENT_TIMEOUT_MS (1000) must be below a third of "
        "HISTORY_PROJECTOR_LEASE_MS (3000 / 3 = 1000"));
    CHECK(1 == parsed.errors.size());

    // the default lease with the old statement timeout default
    auto defaults = projectorEnv();
    defaults["HISTORY_PROJECTOR_PG_STATEMENT_TIMEOUT_MS"] = "5000";
    CHECK(has(parseProjectorSettings(MapEnvironment(defaults), probe()).errors,
        "HISTORY_PROJECTOR_PG_STATEMENT_TIMEOUT_MS (5000) must be below a third of HISTORY_PROJECTOR_LEASE_MS"));

    // the rebuild's lock wait only bounds anything below the statement timeout
    auto rebuild = projectorEnv();
    rebuild["HISTORY_PROJECTOR_REBUILD_LOCK_TIMEOUT_MS"] = "3000";
    CHECK(has(parseProjectorSettings(MapEnvironment(rebuild), probe()).errors,
        "HISTORY_PROJECTOR_PG_STATEMENT_TIMEOUT_MS (3000) must be above HISTORY_PROJECTOR_REBUILD_LOCK_TIMEOUT_MS (3000)"));

    // the schema steps (an upgrade builds indexes): their own bound, never below the statement timeout
    CHECK(600'000 == parseProjectorSettings(MapEnvironment(projectorEnv()), probe()).settings.pgSchemaTimeoutMs);
    auto schema = projectorEnv();
    schema["HISTORY_PROJECTOR_PG_SCHEMA_TIMEOUT_MS"] = "2999";
    const auto shortSchema = parseProjectorSettings(MapEnvironment(schema), probe());
    CHECK(has(shortSchema.errors, "HISTORY_PROJECTOR_PG_SCHEMA_TIMEOUT_MS (2999) must be at least "
        "HISTORY_PROJECTOR_PG_STATEMENT_TIMEOUT_MS (3000)"));
    CHECK(1 == shortSchema.errors.size());
    schema["HISTORY_PROJECTOR_PG_SCHEMA_TIMEOUT_MS"] = "3000";
    CHECK(parseProjectorSettings(MapEnvironment(schema), probe()).ok());

    // PostgreSQL's own bound of a timeout, and a URL it cannot read (named, not quoted)
    schema["HISTORY_PROJECTOR_PG_SCHEMA_TIMEOUT_MS"] = "2147483648";
    schema["HISTORY_PROJECTOR_PG_URL"] = "postgresql://projector:s3cret%zz@10.0.0.20/history";
    const auto refused = parseProjectorSettings(MapEnvironment(schema), probe());
    CHECK(2 == refused.errors.size());
    CHECK(has(refused.errors, "HISTORY_PROJECTOR_PG_SCHEMA_TIMEOUT_MS (2147483648) must be at most 2147483647"));
    CHECK(has(refused.errors, "HISTORY_PROJECTOR_PG_URL must be a postgresql://") && !has(refused.errors, "s3cret"));
}

TEST(projector_settings_watchdog_above_the_archive_timeout)
{
    // an archive control call may wait out its timeout on pj-duty: the default watchdog is above it, so the defaults
    // carry no WARN
    auto env = projectorEnv();
    auto parsed = parseProjectorSettings(MapEnvironment(env), probe());
    CHECK_MSG(parsed.ok(), parsed.errors.empty() ? "" : parsed.errors.front());
    CHECK_MSG(parsed.settings.common.dutyWatchdogMs > parsed.settings.archiveTimeoutMs,
        "default watchdog " + std::to_string(parsed.settings.common.dutyWatchdogMs) + " ms, archive timeout " +
            std::to_string(parsed.settings.archiveTimeoutMs) + " ms");
    CHECK(parsed.settings.warnings.empty());
    // equal: accepted, with a WARN (the call that waits out its timeout reaches the watchdog)
    env["HISTORY_PROJECTOR_DUTY_WATCHDOG_MS"] = "5000";
    env["HISTORY_PROJECTOR_ARCHIVE_TIMEOUT_MS"] = "5000";
    parsed = parseProjectorSettings(MapEnvironment(env), probe());
    CHECK_MSG(parsed.ok(), parsed.errors.empty() ? "" : parsed.errors.front());
    CHECK(has(parsed.settings.warnings,
        "HISTORY_PROJECTOR_DUTY_WATCHDOG_MS (5000) is not above HISTORY_PROJECTOR_ARCHIVE_TIMEOUT_MS (5000)"));
    CHECK(1 == parsed.settings.warnings.size());
    env["HISTORY_PROJECTOR_DUTY_WATCHDOG_MS"] = "5001";
    parsed = parseProjectorSettings(MapEnvironment(env), probe());
    CHECK(parsed.settings.warnings.empty());
}

TEST(projector_writer_horizon)
{
    // pj-duty holds replays and the session only inside the horizon pj-pg last confirmed, even while pj-pg is blocked
    // in a statement
    ProjectorShared shared;
    CHECK(!writerNow(shared, 5));
    shared.writer.store(true);
    shared.writerUntilNs.store(1000);
    CHECK(writerNow(shared, 999));
    CHECK(!writerNow(shared, 1000));
    shared.writer.store(false);
    CHECK(!writerNow(shared, 10));
    // the lease less one renewal interval
    CHECK(6'666'666'667LL == writerHoldNs(10'000));
    CHECK(1'000'000'000LL == writerHoldNs(1500));
}

TEST(projector_lease_uses_the_database_clock_only)
{
    // every lease decision is on the database's clock: no SQL reads a transaction start time and no host time is sent
    std::ifstream in(GW_PROJECTION_STORE_SOURCE);
    CHECK(in.good());
    std::string text((std::istreambuf_iterator<char>(in)), std::istreambuf_iterator<char>());
    for (char &ch : text)
    {
        ch = static_cast<char>(std::tolower(static_cast<unsigned char>(ch)));
    }
    CHECK(std::string::npos != text.find("lease_until = clock_timestamp() + $2::bigint"));
    for (const char *banned : { "now()", "current_timestamp", "transaction_timestamp", "statement_timestamp",
             "localtimestamp", "to_timestamp(", "::timestamptz" })
    {
        CHECK_MSG(std::string::npos == text.find(banned), banned);
    }
}

TEST(projector_settings_embedded_mode)
{
    auto env = projectorEnv();
    env.erase("AERON_DIR");
    env["HISTORY_PROJECTOR_DRIVER_MODE"] = "embedded";
    env["HISTORY_PROJECTOR_DRIVER_DIR"] = "/run/oe";
    const auto parsed = parseProjectorSettings(MapEnvironment(env), probe());
    CHECK_MSG(parsed.ok(), parsed.errors.empty() ? "" : parsed.errors.front());
    CHECK(DriverMode::EMBEDDED == parsed.settings.common.driverMode && "/run/oe" == parsed.settings.common.driverDir);
    env["AERON_DIR"] = "/dev/shm/aeron-host";
    CHECK(has(parseProjectorSettings(MapEnvironment(env), probe()).errors,
        "AERON_DIR is set but HISTORY_PROJECTOR_DRIVER_MODE=embedded"));
}

TEST(projector_readiness)
{
    Status s;
    s.driverConnected = true;
    const std::int64_t now = 100'000'000'000LL;
    ProjectorReadyBounds bounds;
    auto failingNow = [&] { return failing(projectorReadyConditions(s, now, bounds)); };
    CHECK((failingNow() == std::vector<std::string>{ "lease_held", "session_registered", "head_probe_fresh",
        "beat_fresh" }));
    s.leaseHeld = true;
    s.registered = true;
    s.lastHeadProbeNs = now - 2'000'000'000LL;  // 2 s ago, inside 3 s
    s.lastBeatNs = now - 1'000'000'000LL;       // 1 s ago, inside 5 s
    CHECK(failingNow().empty());
    s.halted = true;
    CHECK((failingNow() == std::vector<std::string>{ "not_halted" }));
    s.halted = false;
    s.lastBeatNs = now - 5'000'000'000LL;       // as old as the bound: not ready
    CHECK((failingNow() == std::vector<std::string>{ "beat_fresh" }));
    s.lastBeatNs = now;
    s.lastHeadProbeNs = now - 3'000'000'001LL;
    CHECK((failingNow() == std::vector<std::string>{ "head_probe_fresh" }));
}

TEST(projector_admin_standby_says_so)
{
    AdminView v;
    v.role = Role::PROJECTOR;
    v.processName = "oe-projector";
    v.watchdogMs = 5000;
    v.status.driverConnected = true;
    cluster_tools::runtime::HttpRequest request;
    request.method = "GET";
    request.path = "/ready";
    auto r = adminRoute(request, v);
    CHECK(503 == r.status);
    CHECK_MSG(0 == r.body.rfind("{\"ready\":false,\"role\":\"standby\",\"failing\":[\"lease_held\",", 0), r.body);
    v.status.leaseHeld = true;
    r = adminRoute(request, v);
    CHECK_MSG(std::string::npos != r.body.find("\"role\":\"writer\""), r.body);
    request.path = "/metrics";
    r = adminRoute(request, v);
    CHECK(200 == r.status && std::string::npos != r.body.find("\nprojector_ready 0\n") &&
        std::string::npos != r.body.find("projector_ready_condition{name=\"lease_held\"} 1"));
    request.path = "/ready/session";
    CHECK(404 == adminRoute(request, v).status);
    request.path = "/health";
    r = adminRoute(request, v);
    CHECK(200 == r.status && std::string::npos == r.body.find("\"treasuryLane\"") &&
        std::string::npos == r.body.find("\"events\""));
}

TEST(projector_command_line)
{
    using Args = std::vector<std::string>;
    ProjectorCommand c;
    std::string error;
    CHECK(parseCommand({}, c, error) && ProjectorCommand::Kind::SERVE == c.kind);
    CHECK(parseCommand({ "--rebuild" }, c, error) && ProjectorCommand::Kind::REBUILD == c.kind);
    CHECK(parseCommand({ "--journal-heads" }, c, error) && ProjectorCommand::Kind::JOURNAL_HEADS == c.kind);
    CHECK(parseCommand({ "--begin-at", "501", "--reason", "disk lost" }, c, error) &&
        ProjectorCommand::Kind::BEGIN == c.kind && 501 == c.beginAt && "disk lost" == c.reason);
    for (const Args &bad : { Args{ "" }, Args{ "--version=1" }, Args{ "--rebuild", "now" }, Args{ "--journal-heads", "x" },
             Args{ "--begin-at" }, Args{ "--begin-at", "501" }, Args{ "--begin-at", "501", "--reason" },
             Args{ "--begin-at", "501", "--because", "x" }, Args{ "--begin-at", "501", "--reason", "x", "y" },
             Args{ "--begin-at", "0", "--reason", "x" }, Args{ "--begin-at", "-5", "--reason", "x" },
             Args{ "--begin-at", "05", "--reason", "x" }, Args{ "--begin-at", "5a", "--reason", "x" },
             Args{ "--begin-at", "", "--reason", "x" }, Args{ "--begin-at", "9999999999999999999", "--reason", "x" },
             Args{ "--begin-at", "501", "--reason", "" }, Args{ "--begin-at", "501", "--reason", "  " },
             Args{ "--begin-at", "501", "--reason", "a\nb" }, Args{ "--begin-at", "501", "--reason", std::string(501, 'x') } })
    {
        error.clear();
        CHECK_MSG(!parseCommand(bad, c, error) && !error.empty(), bad[0] + " " + (bad.size() > 1 ? bad[1] : ""));
    }
}

TEST(projector_history_beginning)
{
    using projector::Beginning;
    using projector::JournalRun;
    using projector::SourceRuns;
    const auto first = [](const std::vector<SourceRuns> &s) {
        const std::optional<Beginning> b = projector::beginningOf(s);
        return b ? b->firstSeq : -1;
    };
    CHECK(-1 == first({}));
    CHECK(-1 == first({ { "a", {} }, { "b", {} } }));
    CHECK(1 == first({ { "a", { { 1, 90, 5 } } } }));
    // the earliest over the sources, with that record's time
    const std::optional<Beginning> b =
        projector::beginningOf({ { "a", { { 40, 90, 4000 } } }, { "b", { { 21, 88, 2100 } } }, { "c", { { 60, 90, 6000 } } } });
    CHECK(b && 21 == b->firstSeq && 2100 == b->firstAtUs);
    // what one source lacks another one has: joined, whatever the order they are named in
    CHECK(1 == first({ { "a", { { 1, 30, 5 }, { 61, 90, 6 } } }, { "b", { { 31, 60, 7 } } } }));
    CHECK(1 == first({ { "b", { { 31, 60, 7 } } }, { "a", { { 1, 30, 5 }, { 61, 90, 6 } } } }));
    // a hole no source fills: the history can only begin above it
    CHECK(62 == first({ { "a", { { 1, 30, 5 }, { 62, 90, 6 } } }, { "b", { { 25, 60, 7 } } } }));
    // a recording without a record yet joins where its next record goes; one far above every record has nothing before it
    CHECK(1 == first({ { "a", { { 1, 30, 5 }, { 31, 30, 0 } } } }));
    CHECK(-1 == first({ { "a", { { 1, 30, 5 }, { 41, 40, 0 } } } }));
    CHECK(-1 == first({ { "a", { { 31, 30, 0 } } }, { "b", { { 31, 30, 0 } } } }));

    projector::JournalHeads heads;
    heads.genesisId = 77;
    heads.sources = { { "10.0.0.1:8010", { { 40, 90, 4000 } } }, { "10.0.0.2:8010", { { 21, 88, 2100 } } },
        { "10.0.0.3:8010", {} } };
    CHECK_MSG(projector::headsJson(heads) == R"({"genesisId":77,"firstSeq":21,"firstTimeUs":2100,"heads":[)"
        R"({"endpoint":"10.0.0.1:8010","firstSeq":40,"firstTimeUs":4000},)"
        R"({"endpoint":"10.0.0.2:8010","firstSeq":21,"firstTimeUs":2100},)"
        R"({"endpoint":"10.0.0.3:8010","firstSeq":null,"firstTimeUs":null}]})", projector::headsJson(heads));
}

TEST(projector_last_record_position)
{
    constexpr std::int32_t TERM = 65536;
    constexpr std::int64_t F = projector::RECORD_FRAME;
    const std::int64_t full = TERM / F * F; // where a full term's padding begins
    CHECK(0 == projector::lastRecordPosition(0, F, TERM));
    CHECK(4 * F == projector::lastRecordPosition(0, 5 * F, TERM));
    // the end at a term's end: the last record lies before the padding
    CHECK(full - F == projector::lastRecordPosition(0, TERM, TERM));
    CHECK(TERM + full - F == projector::lastRecordPosition(TERM, 2 * TERM, TERM));
    // just past a term's start, and a recording cut at a segment
    CHECK(TERM == projector::lastRecordPosition(0, TERM + F, TERM));
    CHECK(4 * TERM + 2 * F == projector::lastRecordPosition(4 * TERM, 4 * TERM + 3 * F, TERM));
    // nothing there, or not made of these frames
    CHECK(!projector::lastRecordPosition(0, 0, TERM));
    CHECK(!projector::lastRecordPosition(2 * F, F, TERM));
    CHECK(!projector::lastRecordPosition(0, F + 32, TERM));
    CHECK(!projector::lastRecordPosition(32, F + 32, TERM));
    CHECK(!projector::lastRecordPosition(0, F, 0));
}

TEST(projector_rebuild_refusal)
{
    projector::ProjectionState s;
    // empty: nothing to lose
    CHECK(rebuildRefusal(s, { 501, 1 }, 77).empty());
    s.epoch = 77;
    s.appliedSeq = 900;
    CHECK(rebuildRefusal(s, { 1, 1 }, 77).empty());
    CHECK_MSG(std::string::npos != rebuildRefusal(s, { 501, 1 }, 77).find("begins at journalSeq 1 and the journals only at "
        "501"), rebuildRefusal(s, { 501, 1 }, 77));
    // a history that itself began later may be rebuilt from there on
    s.start = projector::HistoryStart{ 77, 501, 1, "disk lost", 1 };
    CHECK(rebuildRefusal(s, { 501, 1 }, 77).empty() && rebuildRefusal(s, { 400, 1 }, 77).empty());
    CHECK(!rebuildRefusal(s, { 502, 1 }, 77).empty());
    // another genesis: its journals have to begin with record 1
    CHECK(rebuildRefusal(s, { 1, 1 }, 78).empty() && !rebuildRefusal(s, { 501, 1 }, 78).empty());
}
