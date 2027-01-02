// Settings of both binaries: required keys, malformed values, every problem in one pass, defaults recorded, secrets
// redacted, cross-setting rules (driver mode keys, auth modes, treasury lane, binds), unknown names refused.
#include <algorithm>
#include <functional>
#include <map>
#include <set>
#include <string>

#include "Check.h"
#include "RecordReader.h"
#include "gateway/common/Api.h"
#include "gateway/common/Describe.h"
#include "gateway/common/History.h"
#include "gateway/common/ProcessShell.h"
#include "gateway/common/Settings.h"
#include "gateway/common/Wire.h"

using namespace openexchange::gateway;
namespace rt = cluster_tools::runtime;

namespace {

const std::string SECRET_HEX = "00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff";

rt::DirProbe probe(std::set<std::string> dirs = { "/run/oe", "/dev/shm/aeron-host" },
    std::set<std::string> writable = { "/run/oe" })
{
    rt::DirProbe p;
    p.isDirectory = [dirs](const std::string &d) { return dirs.count(d) > 0; };
    p.isWritable = [writable](const std::string &d) { return writable.count(d) > 0; };
    return p;
}

std::map<std::string, std::string> gatewayEnv()
{
    return {
        { "GATEWAY_DRIVER_MODE", "embedded" },
        { "GATEWAY_DRIVER_DIR", "/run/oe" },
        { "GATEWAY_CORE_INGRESS", "0=10.0.0.1:9010,1=10.0.0.2:9010,2=10.0.0.3:9010" },
        { "GATEWAY_CORE_INGRESS_CHANNEL", "aeron:udp?term-length=4m|mtu=8192" },
        { "GATEWAY_CORE_RESPONSE_CHANNEL", "aeron:udp?endpoint=10.0.0.9:0|term-length=4m|mtu=8192" },
        { "CORE_AUTH_CREDENTIAL", "7:GATEWAY:" + SECRET_HEX },
        { "GATEWAY_INSTANCE_ID", "1" },
        { "GATEWAY_HTTP_BIND", "127.0.0.1:8080" },
        { "GATEWAY_ADMIN_BIND", "127.0.0.1:9180" },
        { "GATEWAY_TRUSTED_PROXIES", "127.0.0.1" },
        { "GATEWAY_AUTH_MODES", "api-key" },
        { "GATEWAY_API_KEYS_FILE", "/etc/oe/api-keys" },
    };
}

std::map<std::string, std::string> streamEnv()
{
    return {
        { "STREAM_DRIVER_MODE", "external" },
        { "AERON_DIR", "/dev/shm/aeron-host" },
        { "STREAM_CORE_INGRESS", "0=10.0.0.1:9010" },
        { "STREAM_CORE_INGRESS_CHANNEL", "aeron:udp?term-length=4m|mtu=8192" },
        { "STREAM_CORE_RESPONSE_CHANNEL", "aeron:udp?endpoint=10.0.0.9:0|term-length=4m|mtu=8192" },
        { "CORE_AUTH_CREDENTIAL", "8:GATEWAY:" + SECRET_HEX },
        { "STREAM_INSTANCE_ID", "2" },
        { "STREAM_WS_BIND", "127.0.0.1:8081" },
        { "STREAM_ADMIN_BIND", "127.0.0.1:9181" },
        { "STREAM_TRUSTED_PROXIES", "127.0.0.1" },
        { "STREAM_AUTH_MODES", "api-key" },
        { "GATEWAY_API_KEYS_FILE", "/etc/oe/api-keys" },
    };
}

ParseResult<GatewaySettings> gw(const std::map<std::string, std::string> &env, const rt::DirProbe &p = probe())
{
    return parseGatewaySettings(MapEnvironment(env), p);
}

ParseResult<StreamSettings> st(const std::map<std::string, std::string> &env, const rt::DirProbe &p = probe())
{
    return parseStreamSettings(MapEnvironment(env), p);
}

std::string joined(const std::vector<std::string> &errors)
{
    std::string out;
    for (const std::string &e : errors)
    {
        out += "\n    " + e;
    }
    return out;
}

// Exactly one problem, and it starts with `name` and contains `text`.
template<typename R>
void onlyProblem(const R &r, const std::string &name, const std::string &text = "")
{
    CHECK_MSG(1 == r.errors.size(), name + ": expected one problem, got" + joined(r.errors));
    if (!r.errors.empty())
    {
        CHECK_MSG(0 == r.errors[0].rfind(name, 0), "problem does not start with " + name + ":" + joined(r.errors));
        CHECK_MSG(std::string::npos != r.errors[0].find(text), "problem lacks '" + text + "':" + joined(r.errors));
    }
}

template<typename R>
bool mentions(const R &r, const std::string &text)
{
    return std::any_of(r.errors.begin(), r.errors.end(), [&](const std::string &e) { return std::string::npos != e.find(text); });
}

template<typename R>
const SettingRecord *recordOf(const R &r, const std::string &name)
{
    for (const SettingRecord &rec : r.records)
    {
        if (rec.name == name)
        {
            return &rec;
        }
    }
    return nullptr;
}

std::map<std::string, std::string> with(std::map<std::string, std::string> env,
    const std::map<std::string, std::string> &changes, const std::vector<std::string> &removed = {})
{
    for (const auto &kv : changes)
    {
        env[kv.first] = kv.second;
    }
    for (const std::string &k : removed)
    {
        env.erase(k);
    }
    return env;
}

}

TEST(gateway_valid_settings_parse)
{
    const auto r = gw(gatewayEnv());
    CHECK_MSG(r.ok(), joined(r.errors));
    CHECK(DriverMode::EMBEDDED == r.settings.common.driverMode);
    CHECK("/run/oe" == r.settings.common.driverDir);
    CHECK(10'000 == r.settings.common.driverTimeoutMs);
    CHECK(1 == r.settings.common.instanceId);
    CHECK(9180 == r.settings.common.adminBind.port);
    CHECK(auth_mode::API_KEY == r.settings.common.authModes);
    CHECK(4096 == r.settings.maxInflight);
    CHECK(50 == r.settings.principalRate.count && 1000 == r.settings.principalRate.periodMs);
    CHECK(10 == r.settings.authSourceRate.count && 60'000 == r.settings.authSourceRate.periodMs);
    CHECK(!r.settings.allowTreasuryLane);
}

TEST(stream_valid_settings_parse)
{
    const auto r = st(streamEnv());
    CHECK_MSG(r.ok(), joined(r.errors));
    CHECK(DriverMode::EXTERNAL == r.settings.common.driverMode);
    CHECK("/dev/shm/aeron-host" == r.settings.common.aeronDir);
    CHECK(2 == r.settings.common.instanceId);
    CHECK(r.settings.balanceStream);
    CHECK(65'536 == r.settings.eventWindow);
    CHECK(2048 == r.settings.wsQueueMessages && 2'097'152 == r.settings.wsQueueBytes);
    CHECK(67'108'864 == r.settings.wsQueueTotalBytes);
    onlyProblem(st(with(streamEnv(), { { "STREAM_WS_QUEUE_TOTAL_BYTES", "2097151" } })), "STREAM_WS_QUEUE_TOTAL_BYTES");
}

TEST(gateway_empty_environment_lists_every_required_key_in_one_pass)
{
    const auto r = gw({});
    const std::vector<std::string> required = { "GATEWAY_DRIVER_MODE", "GATEWAY_CORE_INGRESS",
        "GATEWAY_CORE_INGRESS_CHANNEL", "GATEWAY_CORE_RESPONSE_CHANNEL", "CORE_AUTH_CREDENTIAL", "GATEWAY_INSTANCE_ID",
        "GATEWAY_HTTP_BIND", "GATEWAY_ADMIN_BIND", "GATEWAY_AUTH_MODES", "GATEWAY_TRUSTED_PROXIES" };
    CHECK_MSG(required.size() == r.errors.size(), joined(r.errors));
    for (const std::string &key : required)
    {
        CHECK_MSG(mentions(r, key + " is required"), key + " not named:" + joined(r.errors));
    }
}

TEST(stream_empty_environment_lists_every_required_key_in_one_pass)
{
    const auto r = st({});
    const std::vector<std::string> required = { "STREAM_DRIVER_MODE", "STREAM_CORE_INGRESS",
        "STREAM_CORE_INGRESS_CHANNEL", "STREAM_CORE_RESPONSE_CHANNEL", "CORE_AUTH_CREDENTIAL", "STREAM_INSTANCE_ID",
        "STREAM_WS_BIND", "STREAM_ADMIN_BIND", "STREAM_AUTH_MODES", "STREAM_TRUSTED_PROXIES" };
    CHECK_MSG(required.size() == r.errors.size(), joined(r.errors));
    for (const std::string &key : required)
    {
        CHECK_MSG(mentions(r, key + " is required"), key + " not named:" + joined(r.errors));
    }
}

TEST(gateway_every_malformed_value_in_one_pass)
{
    const std::map<std::string, std::string> bad = {
        { "GATEWAY_INSTANCE_ID", "abc" },
        { "GATEWAY_MAX_INFLIGHT", "0" },
        { "GATEWAY_REQUEST_TIMEOUT_MS", "5s" },
        { "GATEWAY_IDLE", "spin" },
        { "GATEWAY_PRINCIPAL_RATE", "50" },
        { "GATEWAY_ALLOW_TREASURY_LANE", "yes" },
        { "GATEWAY_CORS_ORIGINS", "*" },
        { "GATEWAY_DRIVER_TIMEOUT_MS", "100" },
        { "GATEWAY_TRUSTED_PROXIES", "10.0.0.0/33" },
        { "GATEWAY_STREAM_BALANCE", "on" },
    };
    const auto r = gw(with(gatewayEnv(), bad));
    CHECK_MSG(bad.size() == r.errors.size(), joined(r.errors));
    for (const auto &kv : bad)
    {
        CHECK_MSG(mentions(r, kv.first), kv.first + " not named:" + joined(r.errors));
    }
}

TEST(stream_every_malformed_value_in_one_pass)
{
    const std::map<std::string, std::string> bad = {
        { "STREAM_INSTANCE_ID", "-3" },
        { "STREAM_BALANCE_STREAM", "true" },
        { "STREAM_EVENT_WINDOW", "64k" },
        { "STREAM_QUERY_RATE", "50/h" },
        { "STREAM_WS_QUEUE_BYTES", "1 MiB" },
        { "STREAM_IDLE", "" },
        { "STREAM_HEAD_PROBE", "5000" },
    };
    const auto r = st(with(streamEnv(), bad));
    CHECK_MSG(bad.size() == r.errors.size(), joined(r.errors));
    for (const auto &kv : bad)
    {
        CHECK_MSG(mentions(r, kv.first), kv.first + " not named:" + joined(r.errors));
    }
}

TEST(instance_id_must_be_a_positive_int64)
{
    for (const std::string bad : { "abc", "0", "-1", "+5", " 5", "5 ", "9223372036854775808", "1e3", "0x10" })
    {
        onlyProblem(gw(with(gatewayEnv(), { { "GATEWAY_INSTANCE_ID", bad } })), "GATEWAY_INSTANCE_ID", "positive integer");
    }
    const auto max = gw(with(gatewayEnv(), { { "GATEWAY_INSTANCE_ID", "9223372036854775807" } }));
    CHECK_MSG(max.ok(), joined(max.errors));
    CHECK(9223372036854775807LL == max.settings.common.instanceId);
}

// <P>_ENVIRONMENT_ID: a DNS label, named in GET /ready/edge; unset is "" (not named), anything else is refused.
TEST(environment_id_is_a_dns_label)
{
    CHECK(gw(gatewayEnv()).settings.common.environmentId.empty());
    const auto ok = gw(with(gatewayEnv(), { { "GATEWAY_ENVIRONMENT_ID", "demo-2" } }));
    CHECK_MSG(ok.ok() && "demo-2" == ok.settings.common.environmentId, joined(ok.errors));
    const auto s = st(with(streamEnv(), { { "STREAM_ENVIRONMENT_ID", "prod" } }));
    CHECK_MSG(s.ok() && "prod" == s.settings.common.environmentId, joined(s.errors));
    const std::vector<std::string> bads = { "Demo", "-demo", "demo-", "de.mo", "de mo", "de_mo", std::string(64, 'a') };
    for (const std::string &bad : bads)
    {
        onlyProblem(gw(with(gatewayEnv(), { { "GATEWAY_ENVIRONMENT_ID", bad } })), "GATEWAY_ENVIRONMENT_ID", "DNS label");
    }
    onlyProblem(gw(with(gatewayEnv(), { { "GATEWAY_ENVIRONMENT_ID", "" } })), "GATEWAY_ENVIRONMENT_ID", "set but empty");
    CHECK(gw(with(gatewayEnv(), { { "GATEWAY_ENVIRONMENT_ID", std::string(63, 'a') } })).ok());
}

TEST(channels_must_name_mtu_term_length_and_endpoint)
{
    onlyProblem(gw(with(gatewayEnv(), { { "GATEWAY_CORE_INGRESS_CHANNEL", "aeron:udp?term-length=4m" } })),
        "GATEWAY_CORE_INGRESS_CHANNEL", "missing: mtu");
    onlyProblem(gw(with(gatewayEnv(), { { "GATEWAY_CORE_INGRESS_CHANNEL", "aeron:udp?mtu=8192" } })),
        "GATEWAY_CORE_INGRESS_CHANNEL", "missing: term-length");
    onlyProblem(gw(with(gatewayEnv(), { { "GATEWAY_CORE_INGRESS_CHANNEL", "aeron:udp" } })),
        "GATEWAY_CORE_INGRESS_CHANNEL", "missing: term-length, mtu");
    onlyProblem(gw(with(gatewayEnv(), { { "GATEWAY_CORE_INGRESS_CHANNEL",
                    "aeron:udp?endpoint=10.0.0.1:9010|term-length=4m|mtu=8192" } })),
        "GATEWAY_CORE_INGRESS_CHANNEL", "parameter 'endpoint' is not taken");
    onlyProblem(gw(with(gatewayEnv(), { { "GATEWAY_CORE_RESPONSE_CHANNEL", "aeron:udp?term-length=4m|mtu=8192" } })),
        "GATEWAY_CORE_RESPONSE_CHANNEL", "missing: endpoint");
    onlyProblem(gw(with(gatewayEnv(), { { "GATEWAY_CORE_RESPONSE_CHANNEL",
                    "aeron:udp?endpoint=0.0.0.0:0|term-length=4m|mtu=8192" } })),
        "GATEWAY_CORE_RESPONSE_CHANNEL", "0.0.0.0");
    onlyProblem(gw(with(gatewayEnv(), { { "GATEWAY_CORE_RESPONSE_CHANNEL", "aeron:ipc?term-length=4m" } })),
        "GATEWAY_CORE_RESPONSE_CHANNEL", "aeron:udp");
    onlyProblem(gw(with(gatewayEnv(), { { "GATEWAY_CORE_INGRESS", "10.0.0.1:9010" } })), "GATEWAY_CORE_INGRESS");
}

// The exact parameter set of each channel: the required ones are accepted in any order; any other Aeron parameter, or
// one named twice, is refused by name (it would change the channel the core members expect without a check here).
TEST(channels_take_exactly_their_parameters)
{
    for (const std::string ok : { "aeron:udp?term-length=4m|mtu=8192", "aeron:udp?mtu=8192|term-length=4m" })
    {
        const auto r = gw(with(gatewayEnv(), { { "GATEWAY_CORE_INGRESS_CHANNEL", ok } }));
        CHECK_MSG(r.ok(), ok + joined(r.errors));
    }
    const auto resp = gw(with(gatewayEnv(), { { "GATEWAY_CORE_RESPONSE_CHANNEL",
        "aeron:udp?mtu=8192|endpoint=10.0.0.9:0|term-length=4m" } }));
    CHECK_MSG(resp.ok(), joined(resp.errors));
    for (const std::string extra : { "interface=10.0.0.0/24", "ttl=4", "so-sndbuf=2m", "so-rcvbuf=2m", "rcv-wnd=1m",
             "linger=0", "reliable=false", "sparse=true", "control=10.0.0.1:1", "control-mode=dynamic", "tags=1,2",
             "session-id=5", "alias=x", "Mtu=8192" })
    {
        const std::string key = extra.substr(0, extra.find('='));
        onlyProblem(gw(with(gatewayEnv(), { { "GATEWAY_CORE_INGRESS_CHANNEL",
                        "aeron:udp?term-length=4m|mtu=8192|" + extra } })),
            "GATEWAY_CORE_INGRESS_CHANNEL", "parameter '" + key + "' is not taken");
        onlyProblem(gw(with(gatewayEnv(), { { "GATEWAY_CORE_RESPONSE_CHANNEL",
                        "aeron:udp?endpoint=10.0.0.9:0|term-length=4m|mtu=8192|" + extra } })),
            "GATEWAY_CORE_RESPONSE_CHANNEL", "parameter '" + key + "' is not taken");
    }
    onlyProblem(gw(with(gatewayEnv(), { { "GATEWAY_CORE_INGRESS_CHANNEL", "aeron:udp?term-length=4m|mtu=8192|mtu=1408" } })),
        "GATEWAY_CORE_INGRESS_CHANNEL", "parameter 'mtu' is given twice");
    onlyProblem(gw(with(gatewayEnv(), { { "GATEWAY_CORE_RESPONSE_CHANNEL",
                    "aeron:udp?endpoint=10.0.0.9:0|endpoint=10.0.0.8:0|term-length=4m|mtu=8192" } })),
        "GATEWAY_CORE_RESPONSE_CHANNEL", "parameter 'endpoint' is given twice");
    onlyProblem(st(with(streamEnv(), { { "STREAM_CORE_INGRESS_CHANNEL", "aeron:udp?term-length=4m|mtu=8192|ttl=1" } })),
        "STREAM_CORE_INGRESS_CHANNEL", "parameter 'ttl' is not taken");
}

TEST(channel_mtu_and_term_length_values_are_validated)
{
    const auto ingress = [](const std::string &params) {
        return gw(with(gatewayEnv(), { { "GATEWAY_CORE_INGRESS_CHANNEL", "aeron:udp?" + params } }));
    };
    const auto response = [](const std::string &params) {
        return gw(with(gatewayEnv(), { { "GATEWAY_CORE_RESPONSE_CHANNEL", "aeron:udp?endpoint=10.0.0.9:0|" + params } }));
    };
    // mtu: not a number, not a multiple of 32, out of range, not plain decimal
    for (const std::string bad : { "banana", "abc", "8191", "8200", "0", "16", "65536", "65535", "+8192", "-8192",
             "08192", "8192 ", "8k", "1e4" })
    {
        onlyProblem(ingress("term-length=4m|mtu=" + bad), "GATEWAY_CORE_INGRESS_CHANNEL: mtu", "'" + bad + "'");
        onlyProblem(response("term-length=4m|mtu=" + bad), "GATEWAY_CORE_RESPONSE_CHANNEL: mtu", "'" + bad + "'");
    }
    for (const std::string good : { "32", "1408", "8192", "65504" })
    {
        const auto r = ingress("term-length=4m|mtu=" + good);
        CHECK_MSG(r.ok(), good + joined(r.errors));
    }
    // term-length: not a number, not a power of two, out of range, a bad suffix
    for (const std::string bad : { "banana", "abc", "3m", "100k", "65535", "32k", "2g", "4096m", "0", "k", "4mb", "4 m",
             "-4m", "+4m", "04m", "4t", "1099511627776" })
    {
        onlyProblem(ingress("term-length=" + bad + "|mtu=8192"), "GATEWAY_CORE_INGRESS_CHANNEL: term-length",
            "'" + bad + "'");
        onlyProblem(response("term-length=" + bad + "|mtu=8192"), "GATEWAY_CORE_RESPONSE_CHANNEL: term-length",
            "'" + bad + "'");
    }
    // suffix forms, either case, and plain bytes
    for (const std::string good : { "64k", "64K", "4m", "4M", "16m", "1g", "1G", "1024m", "65536", "1073741824" })
    {
        const auto r = response("term-length=" + good + "|mtu=8192");
        CHECK_MSG(r.ok(), good + joined(r.errors));
    }
    // every bad value is its own problem, both channels in one pass
    const auto all = gw(with(gatewayEnv(), { { "GATEWAY_CORE_INGRESS_CHANNEL", "aeron:udp?term-length=3m|mtu=banana" },
        { "GATEWAY_CORE_RESPONSE_CHANNEL", "aeron:udp?endpoint=10.0.0.9:0|term-length=abc|mtu=8200" } }));
    CHECK_MSG(4 == all.errors.size(), joined(all.errors));
    CHECK(mentions(all, "GATEWAY_CORE_INGRESS_CHANNEL: mtu") && mentions(all, "GATEWAY_CORE_INGRESS_CHANNEL: term-length"));
    CHECK(mentions(all, "GATEWAY_CORE_RESPONSE_CHANNEL: mtu") && mentions(all, "GATEWAY_CORE_RESPONSE_CHANNEL: term-length"));
    // a bad value and a missing key are both reported
    const auto both = gw(with(gatewayEnv(), { { "GATEWAY_CORE_INGRESS_CHANNEL", "aeron:udp?term-length=3m" } }));
    CHECK_MSG(2 == both.errors.size() && mentions(both, "missing: mtu") && mentions(both, "term-length must be"),
        joined(both.errors));
    onlyProblem(st(with(streamEnv(), { { "STREAM_CORE_INGRESS_CHANNEL", "aeron:udp?term-length=4m|mtu=9000" } })),
        "STREAM_CORE_INGRESS_CHANNEL: mtu");
}

TEST(credential_must_be_a_gateway_key)
{
    onlyProblem(gw(with(gatewayEnv(), { { "CORE_AUTH_CREDENTIAL", "7:FORWARDER:" + SECRET_HEX } })), "CORE_AUTH_CREDENTIAL",
        "needs GATEWAY");
    onlyProblem(gw(with(gatewayEnv(), { { "CORE_AUTH_CREDENTIAL", "7:GATEWAY:abc" } })), "CORE_AUTH_CREDENTIAL");
    onlyProblem(st(with(streamEnv(), { { "CORE_AUTH_CREDENTIAL", "8:TREASURY:" + SECRET_HEX } })), "CORE_AUTH_CREDENTIAL",
        "needs GATEWAY");
}

TEST(driver_mode_keys_are_strict_both_ways)
{
    onlyProblem(gw(with(gatewayEnv(), {}, { "GATEWAY_DRIVER_MODE", "GATEWAY_DRIVER_DIR" })), "GATEWAY_DRIVER_MODE",
        "required");
    onlyProblem(gw(with(gatewayEnv(), { { "GATEWAY_DRIVER_MODE", "Embedded" } }, { "GATEWAY_DRIVER_DIR" })),
        "GATEWAY_DRIVER_MODE", "exactly embedded or external");
    onlyProblem(gw(with(gatewayEnv(), { { "GATEWAY_DRIVER_DIR", "run/oe" } })), "GATEWAY_DRIVER_DIR", "absolute");
    onlyProblem(gw(with(gatewayEnv(), { { "GATEWAY_DRIVER_DIR", "/nope" } })), "GATEWAY_DRIVER_DIR", "not an existing");
    onlyProblem(gw(with(gatewayEnv(), { { "GATEWAY_DRIVER_DIR", "/dev/shm/aeron-host" } })), "GATEWAY_DRIVER_DIR",
        "not writable");
    onlyProblem(gw(with(gatewayEnv(), { { "AERON_DIR", "/dev/shm/aeron-host" } })), "AERON_DIR", "embedded");
    onlyProblem(gw(with(gatewayEnv(), { { "GATEWAY_DRIVER_MODE", "external" } }, { "GATEWAY_DRIVER_DIR" })), "AERON_DIR",
        "required");
    // external with the embedded key still set: both named
    const auto both = gw(with(gatewayEnv(), { { "GATEWAY_DRIVER_MODE", "external" }, { "AERON_DIR", "/dev/shm/aeron-host" } }));
    onlyProblem(both, "GATEWAY_DRIVER_DIR", "remove it");
    // external: a dir that does not exist (yet) is no driver, not a configuration problem (the connect exits 70);
    // only the form of the path is refused
    const auto missingDir = st(with(streamEnv(), { { "AERON_DIR", "/nope/aeron" } }));
    CHECK_MSG(missingDir.ok() && "/nope/aeron" == missingDir.settings.common.aeronDir, joined(missingDir.errors));
    onlyProblem(st(with(streamEnv(), { { "AERON_DIR", "dev/shm/aeron" } })), "AERON_DIR", "absolute");
    onlyProblem(st(with(streamEnv(), { { "AERON_DIR", "/dev/null" } })), "AERON_DIR", "not a directory");
    onlyProblem(st(with(streamEnv(), { { "AERON_DIR", "" } })), "AERON_DIR", "required");
    const auto ext = gw(with(gatewayEnv(), { { "GATEWAY_DRIVER_MODE", "external" }, { "AERON_DIR", "/dev/shm/aeron-host" } },
        { "GATEWAY_DRIVER_DIR" }));
    CHECK_MSG(ext.ok(), joined(ext.errors));
    const auto timeout = gw(with(gatewayEnv(), { { "GATEWAY_DRIVER_TIMEOUT_MS", "5000" } }));
    CHECK(timeout.ok() && 5000 == timeout.settings.common.driverTimeoutMs);
    onlyProblem(gw(with(gatewayEnv(), { { "GATEWAY_DRIVER_TIMEOUT_MS", "2999" } })), "GATEWAY_DRIVER_TIMEOUT_MS",
        "3000..60000");
}

TEST(user_record_settings)
{
    const gwtest::ReaderKey key;
    const std::map<std::string, std::string> on = with(gatewayEnv(), { { "GATEWAY_AUTH_MODES", "demo" },
        { "GATEWAY_PG_URL", "postgresql://gw:pw@db:5432/gateway" }, { "GATEWAY_USER_RECORD_DIR", "/var/lib/x" },
        { "GATEWAY_USER_RECORD_CERTIFICATE", key.base64 } });
    const auto r = gw(on);
    CHECK_MSG(r.ok() && "/var/lib/x" == r.settings.userRecordDir, joined(r.errors));
    CHECK(!gw(gatewayEnv()).settings.userRecordDir);
    onlyProblem(gw(with(on, {}, { "GATEWAY_USER_RECORD_DIR" })), "GATEWAY_USER_RECORD_DIR", "both or neither");
    onlyProblem(gw(with(on, {}, { "GATEWAY_USER_RECORD_CERTIFICATE" })), "GATEWAY_USER_RECORD_DIR", "both or neither");
    onlyProblem(gw(with(on, { { "GATEWAY_USER_RECORD_DIR", "x" } })), "GATEWAY_USER_RECORD_DIR", "absolute");
    onlyProblem(gw(with(on, { { "GATEWAY_AUTH_MODES", "api-key" } })), "GATEWAY_USER_RECORD_DIR", "needs demo");
    onlyProblem(gw(with(on, { { "GATEWAY_USER_RECORD_CERTIFICATE", "AAAA" } })), "GATEWAY_USER_RECORD_CERTIFICATE",
        "certificate");
}

TEST(auth_modes_and_the_keys_each_needs)
{
    onlyProblem(gw(with(gatewayEnv(), { { "GATEWAY_AUTH_MODES", "api-key,dev" } })), "GATEWAY_AUTH_MODES",
        "GATEWAY_ALLOW_DEV_AUTH=1");
    const auto dev = gw(with(gatewayEnv(), { { "GATEWAY_AUTH_MODES", "dev" }, { "GATEWAY_ALLOW_DEV_AUTH", "1" } }));
    CHECK_MSG(dev.ok(), joined(dev.errors));
    onlyProblem(gw(with(gatewayEnv(), {}, { "GATEWAY_API_KEYS_FILE" })), "GATEWAY_AUTH_MODES", "GATEWAY_API_KEYS_FILE");
    onlyProblem(gw(with(gatewayEnv(), { { "GATEWAY_AUTH_MODES", "api-key,jwt" } })), "GATEWAY_AUTH_MODES",
        "GATEWAY_JWT_SECRET_FILE");
    onlyProblem(gw(with(gatewayEnv(), { { "GATEWAY_AUTH_MODES", "demo,api-key" } })), "GATEWAY_AUTH_MODES",
        "GATEWAY_PG_URL");
    onlyProblem(gw(with(gatewayEnv(), { { "GATEWAY_AUTH_MODES", "api-key,oauth" } })), "GATEWAY_AUTH_MODES", "unknown");
    onlyProblem(gw(with(gatewayEnv(), { { "GATEWAY_AUTH_MODES", "api-key,api-key" } })), "GATEWAY_AUTH_MODES", "twice");
    onlyProblem(gw(with(gatewayEnv(), { { "GATEWAY_AUTH_MODES", "api-key," } })), "GATEWAY_AUTH_MODES", "no empty item");
    onlyProblem(st(with(streamEnv(), { { "STREAM_AUTH_MODES", "demo" } })), "STREAM_AUTH_MODES", "GATEWAY_PG_URL");
    const auto demo = st(with(streamEnv(), { { "STREAM_AUTH_MODES", "demo" },
        { "GATEWAY_PG_URL", "postgresql://gw:pw@db:5432/gateway" } }));
    CHECK_MSG(demo.ok(), joined(demo.errors));
    onlyProblem(gw(with(gatewayEnv(), { { "GATEWAY_PG_URL", "mysql://x" } })), "GATEWAY_PG_URL");
    onlyProblem(gw(with(gatewayEnv(), { { "GATEWAY_MONEY_PG_URL", "mysql://x" } })), "GATEWAY_MONEY_PG_URL");
    // a URL that cannot be read: the variable is named, no part of the value is
    for (const char *url : { "postgresql://gw:s3cret%zz@db/gw", "postgresql://gw:s3/cret@db/gw", "postgresql://gw:s3cret/gw" })
    {
        for (const char *name : { "GATEWAY_PG_URL", "GATEWAY_MONEY_PG_URL" })
        {
            const auto p = gw(with(gatewayEnv(), { { name, url } }));
            onlyProblem(p, name);
            CHECK(p.errors.empty() || std::string::npos == p.errors[0].find("s3"));
            const SettingRecord *shown = recordOf(p, name);
            CHECK(nullptr == shown || std::string::npos == shown->value.find("s3"));
        }
        onlyProblem(st(with(streamEnv(), { { "GATEWAY_PG_URL", url } })), "GATEWAY_PG_URL");
    }
    onlyProblem(st(with(streamEnv(), { { "STREAM_PG_STATEMENT_TIMEOUT_MS", "2147483648" } })), "STREAM_PG_STATEMENT_TIMEOUT_MS",
        "at most 2147483647");
    {
        // the money database is its own setting: never GATEWAY_PG_URL standing in for it, and secret in /health
        const auto r = gw(with(gatewayEnv(), { { "GATEWAY_PG_URL", "postgresql://gw:pw@db:5432/gateway" } }));
        CHECK(r.ok() && !r.settings.moneyPgUrl);
        const auto m = gw(with(gatewayEnv(), { { "GATEWAY_MONEY_PG_URL", "postgresql://gw:pw@money:5432/core" } }));
        CHECK(m.ok() && m.settings.moneyPgUrl && "postgresql://gw:pw@money:5432/core" == *m.settings.moneyPgUrl);
        const SettingRecord *rec = recordOf(m, "GATEWAY_MONEY_PG_URL");
        CHECK(nullptr != rec && std::string::npos == rec->value.find("pw@money"));
    }
}

// What a published build says it accepts (`--describe`, gateway/common/Describe.h): exactly the keys its settings pass
// reads, whatever the environment (no key is read only on some path, so the list read on an empty environment is the
// whole table), every one of them accepted (not refused as unknown) when set.
template<typename Parse>
void checkSettingsList(const std::vector<std::string> &keys, const std::vector<std::map<std::string, std::string>> &envs,
    Parse parse, const std::string &what)
{
    CHECK_MSG(!keys.empty() && std::is_sorted(keys.begin(), keys.end())
            && std::adjacent_find(keys.begin(), keys.end()) == keys.end(), what + ": not sorted and unique");
    for (const auto &env : envs)
    {
        const auto p = parse(env);
        CHECK_MSG(p.known == keys, what + ": the keys read depend on the environment:" + joined(p.known));
    }
    std::map<std::string, std::string> all;
    for (const std::string &k : keys)
    {
        all[k] = "x";
    }
    for (const std::string &e : parse(all).errors)
    {
        CHECK_MSG(std::string::npos == e.find("is not a setting of this process"), what + ": " + e);
    }
}

TEST(gateway_describe_lists_every_key_the_settings_pass_reads)
{
    const Description d = gatewayDescription();
    for (const char *k : { "GATEWAY_DRIVER_MODE", "GATEWAY_FAUCET_RATE", "GATEWAY_FAUCET_BURST", "GATEWAY_FAUCET_MAX_AMOUNT",
             "GATEWAY_TRUSTED_PROXIES", "GATEWAY_HTTP_IDLE_TIMEOUT_MS", "GATEWAY_ALLOW_TREASURY_LANE", "GATEWAY_PG_URL",
             "AERON_DIR", "CORE_AUTH_CREDENTIAL" })
    {
        CHECK_MSG(std::find(d.settings.begin(), d.settings.end(), k) != d.settings.end(), std::string(k) + " is not in the list");
    }
    const std::string cred = "9:TREASURY:" + SECRET_HEX;
    checkSettingsList(d.settings, {
            gatewayEnv(),
            with(gatewayEnv(), { { "GATEWAY_DRIVER_MODE", "external" }, { "AERON_DIR", "/dev/shm/aeron-host" } }),
            with(gatewayEnv(), { { "GATEWAY_ALLOW_TREASURY_LANE", "1" }, { "GATEWAY_TREASURY_CREDENTIAL", cred },
                                   { "GATEWAY_FAUCET_MAX_AMOUNT", "1:1000" }, { "GATEWAY_CORS_ORIGINS", "https://a.example" } }),
        }, [](const auto &env) { return gw(env); }, "oe-gateway");
}

TEST(stream_describe_lists_every_key_the_settings_pass_reads)
{
    const Description d = streamDescription();
    for (const char *k : { "STREAM_DRIVER_MODE", "STREAM_WS_BIND", "GATEWAY_API_KEYS_FILE", "AERON_DIR", "CORE_AUTH_CREDENTIAL" })
    {
        CHECK_MSG(std::find(d.settings.begin(), d.settings.end(), k) != d.settings.end(), std::string(k) + " is not in the list");
    }
    checkSettingsList(d.settings, {
            streamEnv(),
            with(streamEnv(), { { "STREAM_DRIVER_MODE", "embedded" }, { "STREAM_DRIVER_DIR", "/run/oe" } }, { "AERON_DIR" }),
            with(streamEnv(), { { "STREAM_BALANCE_STREAM", "off" } }),
        }, [](const auto &env) { return st(env); }, "oe-stream");
}

// The interfaces each binary describes are the constants its paths, decoders and readers are spelt from.
TEST(describe_names_the_interfaces_from_the_code_constants)
{
    CHECK_MSG(gatewayDescribeJson() == describeJson(gatewayDescription()), gatewayDescribeJson());
    const std::string gwJson = gatewayDescribeJson();
    const std::string m = std::to_string(wire::MONEY_SCHEMA_VERSION);
    const std::string r = std::to_string(history::MONEY_READ_CONTRACT_VERSION);
    const std::string api = std::to_string(api::GATEWAY_API_VERSION);
    CHECK_MSG(std::string::npos != gwJson.find("],\"provides\":{\"funded-demo-balances\":1,\"gateway-api\":" + api +
        ",\"manual-demo-balances\":1,\"market-catalog\":1,\"ready-edge\":1,\"ready-edge-environment\":1,\"simulator-any-market\":1},"
        "\"requires\":{\"money-read-db\":[" + r + "," + r + "],\"money-wire\":[" + m + "," + m + "]}}"), gwJson);
    CHECK_MSG(0 == gwJson.rfind("{\"settings\":[\"", 0), gwJson);
    const std::string stJson = streamDescribeJson();
    CHECK_MSG(std::string::npos != stJson.find("],\"provides\":{\"gateway-api\":" + api + "},\"requires\":{\"money-wire\":[" +
        m + "," + m + "]}}"), stJson);
    // the numbers behind them, as the decoders and paths use them
    CHECK(15 == wire::MONEY_SCHEMA_VERSION && 2 == history::MONEY_READ_CONTRACT_VERSION && 2 == api::GATEWAY_API_VERSION);
    CHECK("/api/v2" == api::API_BASE && "/ws/v2" == api::USER_STREAM_PATH);
    CHECK("gateway_balance_movements_v2" == history::MOVEMENTS_RELATION);
}

TEST(manual_demo_transfers_require_a_scoped_environment_and_named_limits)
{
    const auto env = with(gatewayEnv(), { { "GATEWAY_ALLOW_TREASURY_LANE", "manual-test" },
        { "GATEWAY_TREASURY_CREDENTIAL", "9:TREASURY:" + SECRET_HEX },
        { "GATEWAY_FAUCET_MAX_AMOUNT", "0:BTC:0.00000001,4:USD:100" } });
    CHECK(!gw(env).ok());
    const auto scoped = with(env, { { "GATEWAY_ENVIRONMENT_ID", "test-123" } });
    for (const char *mode : { "manual-test", "manual-devbox" })
    {
        const auto result = gw(with(scoped, { { "GATEWAY_ALLOW_TREASURY_LANE", mode } }));
        CHECK_MSG(result.ok(), joined(result.errors));
        CHECK(result.settings.allowTreasuryLane && result.settings.manualDemoTransfers);
        CHECK(2 == result.settings.faucetMaxAmount.size() && "BTC" == result.settings.faucetMaxAmount[0].code);
    }
    for (const char *mode : { "manual-prod", "manual-preprod", "manual", "1", "0", "" })
    {
        CHECK(!gw(with(scoped, { { "GATEWAY_ALLOW_TREASURY_LANE", mode } })).ok());
    }
    for (const char *cap : { "0:5", "00:BTC:1", "64:BTC:1", "0::1", "0:btc:1", "0:USD:0",
             "1:BTC:1,1:ETH:2", "1:BTC:1,2:BTC:2", "1:BTC:1.0", "1:BTC:92233720368.54775808" })
    {
        CHECK_MSG(!gw(with(scoped, { { "GATEWAY_FAUCET_MAX_AMOUNT", cap } })).ok(), cap);
    }
}

TEST(funded_demo_requires_scoped_non_overlapping_named_amounts)
{
    const auto env = with(gatewayEnv(), { { "GATEWAY_ALLOW_TREASURY_LANE", "funded-devbox" },
        { "GATEWAY_TREASURY_CREDENTIAL", "9:TREASURY:" + SECRET_HEX },
        { "GATEWAY_FAUCET_MAX_AMOUNT", "0:BTC:0:0.00000001:5,4:USD:2:10000:0" } });
    CHECK(!gw(env).ok());
    const auto scoped = with(env, { { "GATEWAY_ENVIRONMENT_ID", "sandbox-1" } });
    for (const char *mode : { "funded-devbox", "funded-test" })
    {
        const auto r = gw(with(scoped, { { "GATEWAY_ALLOW_TREASURY_LANE", mode } }));
        CHECK_MSG(r.ok(), joined(r.errors));
        CHECK(r.settings.fundedDemo && r.settings.allowTreasuryLane && !r.settings.manualDemoTransfers);
        const auto &caps = r.settings.faucetMaxAmount;
        CHECK(caps.size() == 2 && caps[0].registrationUnits == 1 && caps[0].simulatorUnits == 500000000);
        CHECK(caps[0].amount == "0" && caps[1].registrationUnits == 1000000000000 && !caps[1].simulatorUnits);
    }
    for (const char *mode : { "funded-prod", "funded-preprod", "manual-devbox", "manual-test", "1", "0" })
    {
        CHECK(!gw(with(scoped, { { "GATEWAY_ALLOW_TREASURY_LANE", mode } })).ok());
    }
    for (const char *cap : { "0:5", "1:BTC:1", "1:BTC:1:1", "0:USD:0:0:0", "64:USD:0:1:0", "0:BTC:0:-1:2",
            "0:btc:0:1:0", "1:BTC:0:1:2,1:USD:0:1:2", "0:BTC:0:1:0,1:BTC:1:0:0", "1:BTC:0:0:0.000000001",
            "1:BTC:0:1:0:0", "0:USD:0:92233720368.54775808:0", "1:ETH:0:0:00", "1:ETH:1.0:0:0" })
    {
        CHECK_MSG(!gw(with(scoped, { { "GATEWAY_FAUCET_MAX_AMOUNT", cap } })).ok(), cap);
    }
}

TEST(treasury_lane_needs_flag_credential_and_caps_together)
{
    const std::string cred = "9:TREASURY:" + SECRET_HEX;
    onlyProblem(gw(with(gatewayEnv(), { { "GATEWAY_TREASURY_CREDENTIAL", cred } })), "GATEWAY_TREASURY_CREDENTIAL",
        "without an enabled GATEWAY_ALLOW_TREASURY_LANE mode");
    const auto flagOnly = gw(with(gatewayEnv(), { { "GATEWAY_ALLOW_TREASURY_LANE", "1" },
        { "GATEWAY_FAUCET_MAX_AMOUNT", "1:1000" } }));
    onlyProblem(flagOnly, "an enabled GATEWAY_ALLOW_TREASURY_LANE needs GATEWAY_TREASURY_CREDENTIAL");
    onlyProblem(gw(with(gatewayEnv(), { { "GATEWAY_ALLOW_TREASURY_LANE", "1" }, { "GATEWAY_TREASURY_CREDENTIAL", cred } })),
        "an enabled GATEWAY_ALLOW_TREASURY_LANE needs GATEWAY_FAUCET_MAX_AMOUNT");
    onlyProblem(gw(with(gatewayEnv(), { { "GATEWAY_ALLOW_TREASURY_LANE", "1" },
                    { "GATEWAY_TREASURY_CREDENTIAL", "9:GATEWAY:" + SECRET_HEX }, { "GATEWAY_FAUCET_MAX_AMOUNT", "1:5" } })),
        "GATEWAY_TREASURY_CREDENTIAL", "needs TREASURY");
    onlyProblem(gw(with(gatewayEnv(), { { "GATEWAY_ALLOW_TREASURY_LANE", "1" }, { "GATEWAY_TREASURY_CREDENTIAL", cred },
                    { "GATEWAY_FAUCET_MAX_AMOUNT", "1:5,1:6" } })),
        "GATEWAY_FAUCET_MAX_AMOUNT", "twice");
    onlyProblem(gw(with(gatewayEnv(), { { "GATEWAY_ALLOW_TREASURY_LANE", "1" }, { "GATEWAY_TREASURY_CREDENTIAL", cred },
                    { "GATEWAY_FAUCET_MAX_AMOUNT", "1:0.123456789" } })),
        "GATEWAY_FAUCET_MAX_AMOUNT");
    const auto on = gw(with(gatewayEnv(), { { "GATEWAY_ALLOW_TREASURY_LANE", "1" }, { "GATEWAY_TREASURY_CREDENTIAL", cred },
        { "GATEWAY_FAUCET_MAX_AMOUNT", "1:1000,2:0.5" } }));
    CHECK_MSG(on.ok(), joined(on.errors));
    CHECK(on.settings.allowTreasuryLane && on.settings.treasuryCredentials.has_value());
    CHECK(2 == on.settings.faucetMaxAmount.size());
    // asset 0 is a real asset id (the core's validAsset accepts it): a cap can name it
    const auto zero = gw(with(gatewayEnv(), { { "GATEWAY_ALLOW_TREASURY_LANE", "1" }, { "GATEWAY_TREASURY_CREDENTIAL", cred },
        { "GATEWAY_FAUCET_MAX_AMOUNT", "0:1000,1:5" } }));
    CHECK_MSG(zero.ok() && 2 == zero.settings.faucetMaxAmount.size() && 0 == zero.settings.faucetMaxAmount[0].assetId,
        "asset 0 refused in GATEWAY_FAUCET_MAX_AMOUNT: " + joined(zero.errors));
    onlyProblem(gw(with(gatewayEnv(), { { "GATEWAY_ALLOW_TREASURY_LANE", "1" }, { "GATEWAY_TREASURY_CREDENTIAL", cred },
                    { "GATEWAY_FAUCET_MAX_AMOUNT", "-1:5" } })),
        "GATEWAY_FAUCET_MAX_AMOUNT");
}

TEST(faucet_cap_out_of_money_range_is_a_settings_problem)
{
    // the form is right but the amount is above INT64_MAX in units: the money parser the faucet route uses refuses it,
    // so the settings pass refuses it too (no cap is left out at run time)
    onlyProblem(gw(with(gatewayEnv(), { { "GATEWAY_FAUCET_MAX_AMOUNT", "1:99999999999999999999" } })),
        "GATEWAY_FAUCET_MAX_AMOUNT", "out of range");
    onlyProblem(gw(with(gatewayEnv(), { { "GATEWAY_FAUCET_MAX_AMOUNT", "1:5,2:92233720368.54775808" } })),
        "GATEWAY_FAUCET_MAX_AMOUNT", "asset 2");
    const auto max = gw(with(gatewayEnv(), { { "GATEWAY_FAUCET_MAX_AMOUNT", "1:92233720368.54775807" } }));
    CHECK_MSG(max.ok() && 1 == max.settings.faucetMaxAmount.size(), joined(max.errors));
}

TEST(faucet_burst_defaults_to_one_period_and_takes_a_positive_integer)
{
    const auto plain = gw(gatewayEnv());
    CHECK_MSG(plain.ok() && 1 == plain.settings.faucetBurst, joined(plain.errors)); // "1/s": one token
    const auto perMin = gw(with(gatewayEnv(), { { "GATEWAY_FAUCET_RATE", "60/min" } }));
    CHECK_MSG(perMin.ok() && 60 == perMin.settings.faucetBurst, joined(perMin.errors)); // one period's count
    const auto one = gw(with(gatewayEnv(), { { "GATEWAY_FAUCET_RATE", "15/min" }, { "GATEWAY_FAUCET_BURST", "1" } }));
    CHECK_MSG(one.ok() && 1 == one.settings.faucetBurst && 15 == one.settings.faucetRate.count, joined(one.errors));
    for (const std::string bad : { "0", "-1", "1.5", "1/s", "" })
    {
        onlyProblem(gw(with(gatewayEnv(), { { "GATEWAY_FAUCET_BURST", bad } })), "GATEWAY_FAUCET_BURST");
    }
}

TEST(binds_admin_is_ipv4_and_never_the_public_listener)
{
    onlyProblem(gw(with(gatewayEnv(), { { "GATEWAY_ADMIN_BIND", "0.0.0.0:8080" } })), "GATEWAY_ADMIN_BIND",
        "same listener");
    // a wildcard admin bind takes the port on every address, the public 127.0.0.1 one included
    onlyProblem(gw(with(gatewayEnv(), { { "GATEWAY_ADMIN_BIND", "0.0.0.0:8080" }, { "GATEWAY_HTTP_BIND", "127.0.0.1:8080" } })),
        "GATEWAY_ADMIN_BIND", "same listener");
    // localhost is 127.0.0.1, on either side
    onlyProblem(gw(with(gatewayEnv(), { { "GATEWAY_ADMIN_BIND", "localhost:8080" }, { "GATEWAY_HTTP_BIND", "127.0.0.1:8080" } })),
        "GATEWAY_ADMIN_BIND", "same listener");
    onlyProblem(gw(with(gatewayEnv(), { { "GATEWAY_ADMIN_BIND", "127.0.0.1:8080" }, { "GATEWAY_HTTP_BIND", "localhost:8080" } })),
        "GATEWAY_ADMIN_BIND", "same listener");
    onlyProblem(st(with(streamEnv(), { { "STREAM_ADMIN_BIND", "0.0.0.0:8081" }, { "STREAM_WS_BIND", "[::1]:8081" } })),
        "STREAM_ADMIN_BIND", "same listener");
    // other ports are two listeners
    const auto apart = gw(with(gatewayEnv(), { { "GATEWAY_ADMIN_BIND", "0.0.0.0:9180" }, { "GATEWAY_HTTP_BIND", "127.0.0.1:8080" } }));
    CHECK_MSG(apart.ok(), joined(apart.errors));
    onlyProblem(gw(with(gatewayEnv(), { { "GATEWAY_ADMIN_BIND", "admin.local:9180" } })), "GATEWAY_ADMIN_BIND", "IPv4");
    onlyProblem(gw(with(gatewayEnv(), { { "GATEWAY_ADMIN_BIND", "127.0.0.1:70000" } })), "GATEWAY_ADMIN_BIND", "0..65535");
    onlyProblem(gw(with(gatewayEnv(), { { "GATEWAY_HTTP_BIND", "8080" } })), "GATEWAY_HTTP_BIND", "host:port");
}

TEST(public_plaintext_backends_are_loopback_only)
{
    for (const std::string bind : { "0.0.0.0:8080", "10.0.0.5:8080", "[::]:8080", "[2001:db8::1]:8080" })
    {
        onlyProblem(gw(with(gatewayEnv(), { { "GATEWAY_HTTP_BIND", bind } })), "GATEWAY_HTTP_BIND", "loopback");
    }
    for (const std::string bind : { "0.0.0.0:8081", "10.0.0.5:8081", "[::]:8081", "[2001:db8::1]:8081" })
    {
        onlyProblem(st(with(streamEnv(), { { "STREAM_WS_BIND", bind } })), "STREAM_WS_BIND", "loopback");
    }
    for (const std::string bind : { "localhost:8080", "127.0.0.2:8080", "[::1]:8080" })
    {
        const auto r = gw(with(gatewayEnv(), { { "GATEWAY_HTTP_BIND", bind } }));
        CHECK_MSG(r.ok(), joined(r.errors));
    }
    for (const std::string bind : { "localhost:8081", "127.0.0.2:8081", "[::1]:8081" })
    {
        const auto r = st(with(streamEnv(), { { "STREAM_WS_BIND", bind } }));
        CHECK_MSG(r.ok(), joined(r.errors));
    }
}

TEST(set_but_empty_is_a_problem_not_the_default)
{
    onlyProblem(gw(with(gatewayEnv(), { { "GATEWAY_CORS_ORIGINS", "" } })), "GATEWAY_CORS_ORIGINS", "set but empty");
    onlyProblem(gw(with(gatewayEnv(), { { "GATEWAY_MAX_BODY_BYTES", "" } })), "GATEWAY_MAX_BODY_BYTES");
    onlyProblem(gw(with(gatewayEnv(), { { "GATEWAY_IDLE", "" } })), "GATEWAY_IDLE",
        "must be exactly busy_spin, backoff or sleep");
    onlyProblem(gw(with(gatewayEnv(), { { "GATEWAY_DRIVER_TIMEOUT_MS", "" } })), "GATEWAY_DRIVER_TIMEOUT_MS",
        "set but empty");
    const auto empty = st(with(streamEnv(), { { "STREAM_DRIVER_TIMEOUT_MS", "" } }));
    CHECK_MSG(!mentions(empty, "required"), joined(empty.errors));
}

TEST(status_interval_and_embedded_retry_are_settings)
{
    const auto d = gw(gatewayEnv());
    CHECK_MSG(d.ok(), joined(d.errors));
    CHECK(100 == d.settings.common.statusIntervalMs && 1000 == d.settings.common.embeddedRetryMs);
    const SettingRecord *interval = recordOf(d, "GATEWAY_STATUS_INTERVAL_MS");
    CHECK(nullptr != interval && "100" == interval->value && "default" == interval->source);
    const SettingRecord *retry = recordOf(d, "GATEWAY_EMBEDDED_RETRY_MS");
    CHECK(nullptr != retry && "1000" == retry->value && "default" == retry->source);

    const auto set = gw(with(gatewayEnv(), { { "GATEWAY_STATUS_INTERVAL_MS", "250" }, { "GATEWAY_EMBEDDED_RETRY_MS", "1500" } }));
    CHECK_MSG(set.ok(), joined(set.errors));
    CHECK(250 == set.settings.common.statusIntervalMs && 1500 == set.settings.common.embeddedRetryMs);
    const SettingRecord *setRetry = recordOf(set, "GATEWAY_EMBEDDED_RETRY_MS");
    CHECK(nullptr != setRetry && "1500" == setRetry->value && "set" == setRetry->source);

    for (const std::string bad : { "0", "-1", "abc", "100ms", "" })
    {
        onlyProblem(gw(with(gatewayEnv(), { { "GATEWAY_STATUS_INTERVAL_MS", bad } })), "GATEWAY_STATUS_INTERVAL_MS");
        onlyProblem(gw(with(gatewayEnv(), { { "GATEWAY_EMBEDDED_RETRY_MS", bad } })), "GATEWAY_EMBEDDED_RETRY_MS");
    }
    // stream (external): the interval is recorded; the embedded retry has no meaning there and is refused when set
    const auto s = st(streamEnv());
    const SettingRecord *streamInterval = recordOf(s, "STREAM_STATUS_INTERVAL_MS");
    CHECK(nullptr != streamInterval && "default" == streamInterval->source);
    onlyProblem(st(with(streamEnv(), { { "STREAM_EMBEDDED_RETRY_MS", "500" } })), "STREAM_EMBEDDED_RETRY_MS",
        "external");
}

TEST(unknown_names_with_the_own_prefix_are_refused)
{
    onlyProblem(gw(with(gatewayEnv(), { { "GATEWAY_REQUEST_TIMEOUT", "100" } })), "GATEWAY_REQUEST_TIMEOUT",
        "not a setting");
    // oe-stream reads the shared GATEWAY_ auth keys and refuses every other GATEWAY_ name, oe-gateway's own included
    // (it would be ignored there)
    const auto shared = st(with(streamEnv(), { { "GATEWAY_TOKEN_CACHE_TTL_MS", "5000" }, { "GATEWAY_TOKEN_STALE_MS", "9000" },
        { "GATEWAY_ALLOW_DEV_AUTH", "0" } }));
    CHECK_MSG(shared.ok(), joined(shared.errors));
    onlyProblem(st(with(streamEnv(), { { "GATEWAY_MAX_INFLIGHT", "5" } })), "GATEWAY_MAX_INFLIGHT", "not a setting");
    onlyProblem(st(with(streamEnv(), { { "GATEWAY_SOMETHING", "x" } })), "GATEWAY_SOMETHING", "not a setting");
    onlyProblem(st(with(streamEnv(), { { "GATEWAY_HTTP_BIND", "0.0.0.0:8080" } })), "GATEWAY_HTTP_BIND", "not a setting");
    const auto two = st(with(streamEnv(), { { "GATEWAY_MAX_INFLIGHT", "5" }, { "GATEWAY_CORS_ORIGINS", "https://a.b" } }));
    CHECK_MSG(2 == two.errors.size() && mentions(two, "GATEWAY_MAX_INFLIGHT") && mentions(two, "GATEWAY_CORS_ORIGINS"),
        joined(two.errors));
    onlyProblem(st(with(streamEnv(), { { "STREAM_WINDOW", "5" } })), "STREAM_WINDOW", "not a setting");
    const auto g = gw(with(gatewayEnv(), { { "STREAM_EVENT_WINDOW", "5" } }));
    CHECK_MSG(g.ok(), joined(g.errors));
}

TEST(token_stale_key_is_never_silently_ignored)
{
    // GATEWAY_TOKEN_CACHE_STALE_MS is a second spelling of GATEWAY_TOKEN_STALE_MS: both binaries refuse it by name
    onlyProblem(gw(with(gatewayEnv(), { { "GATEWAY_TOKEN_CACHE_STALE_MS", "1000" } })), "GATEWAY_TOKEN_CACHE_STALE_MS",
        "use GATEWAY_TOKEN_STALE_MS");
    onlyProblem(st(with(streamEnv(), { { "GATEWAY_TOKEN_CACHE_STALE_MS", "1000" } })), "GATEWAY_TOKEN_CACHE_STALE_MS",
        "use GATEWAY_TOKEN_STALE_MS");
    const auto ok = st(with(streamEnv(), { { "GATEWAY_TOKEN_STALE_MS", "1000" }, { "GATEWAY_TOKEN_CACHE_TTL_MS", "1000" } }));
    // the bound is short by default and cannot be set long
    CHECK(30'000 == st(streamEnv()).settings.common.tokenStaleMs && 30'000 == gw(gatewayEnv()).settings.common.tokenStaleMs);
    onlyProblem(gw(with(gatewayEnv(), { { "GATEWAY_TOKEN_STALE_MS", "60001" } })), "GATEWAY_TOKEN_STALE_MS must be at most 60000");
    CHECK(gw(with(gatewayEnv(), { { "GATEWAY_TOKEN_STALE_MS", "60000" } })).ok());
    CHECK_MSG(ok.ok() && 1000 == ok.settings.common.tokenStaleMs, joined(ok.errors));
}

// The TTL serves a token without asking the store: above the stale bound it would undo that bound.
TEST(token_cache_ttl_is_not_above_the_stale_bound)
{
    const auto ttl = [](const char *value) { return std::pair<std::string, std::string>("GATEWAY_TOKEN_CACHE_TTL_MS", value); };
    const char *text = "GATEWAY_TOKEN_CACHE_TTL_MS (600000) must not be above GATEWAY_TOKEN_STALE_MS (30000)";
    onlyProblem(gw(with(gatewayEnv(), { ttl("600000") })), text);
    onlyProblem(st(with(streamEnv(), { ttl("600000") })), text);
    onlyProblem(gw(with(gatewayEnv(), { { "GATEWAY_TOKEN_STALE_MS", "4000" } })), "GATEWAY_TOKEN_CACHE_TTL_MS (5000)",
        "GATEWAY_TOKEN_STALE_MS (4000)");
    CHECK(gw(with(gatewayEnv(), { ttl("30000") })).ok());
    CHECK(gw(with(gatewayEnv(), { ttl("60000"), { "GATEWAY_TOKEN_STALE_MS", "60000" } })).ok());
}

TEST(cors_star_is_refused)
{
    onlyProblem(gw(with(gatewayEnv(), { { "GATEWAY_CORS_ORIGINS", "https://a.example,*" } })), "GATEWAY_CORS_ORIGINS",
        "'*' is refused");
    onlyProblem(gw(with(gatewayEnv(), { { "GATEWAY_CORS_ORIGINS", "https://a.example/path" } })), "GATEWAY_CORS_ORIGINS");
    const auto ok = gw(with(gatewayEnv(), { { "GATEWAY_CORS_ORIGINS", "https://a.example,http://localhost:5173" } }));
    CHECK_MSG(ok.ok() && 2 == ok.settings.corsOrigins.size(), joined(ok.errors));
}

TEST(history_default_must_not_exceed_max)
{
    onlyProblem(gw(with(gatewayEnv(), { { "GATEWAY_HISTORY_LIMIT_DEFAULT", "2000" } })), "GATEWAY_HISTORY_LIMIT_DEFAULT");
    const auto ok = gw(with(gatewayEnv(), { { "GATEWAY_HISTORY_LIMIT_DEFAULT", "2000" },
        { "GATEWAY_HISTORY_LIMIT_MAX", "5000" } }));
    CHECK_MSG(ok.ok(), joined(ok.errors));
}

TEST(stream_timing_pairs_are_cross_checked)
{
    const auto d = st(streamEnv());
    CHECK_MSG(d.ok(), joined(d.errors));
    CHECK(d.settings.readyStaleMs > d.settings.headProbeMs && d.settings.wsPingMs < d.settings.wsIdleMs);
    onlyProblem(st(with(streamEnv(), { { "STREAM_READY_STALE_MS", "5000" } })), "STREAM_READY_STALE_MS",
        "above STREAM_HEAD_PROBE_MS");
    onlyProblem(st(with(streamEnv(), { { "STREAM_HEAD_PROBE_MS", "20000" } })), "STREAM_READY_STALE_MS");
    const auto stale = st(with(streamEnv(), { { "STREAM_HEAD_PROBE_MS", "1000" },
        { "STREAM_READY_STALE_MS", "1001" } }));
    CHECK_MSG(stale.ok(), joined(stale.errors));
    onlyProblem(st(with(streamEnv(), { { "STREAM_WS_PING_MS", "60000" } })), "STREAM_WS_PING_MS",
        "below STREAM_WS_IDLE_MS");
    onlyProblem(st(with(streamEnv(), { { "STREAM_WS_IDLE_MS", "10000" } })), "STREAM_WS_PING_MS");
    const auto ping = st(with(streamEnv(), { { "STREAM_WS_PING_MS", "59999" } }));
    CHECK_MSG(ping.ok(), joined(ping.errors));
}

TEST(every_setting_is_recorded_with_its_source)
{
    const auto r = gw(gatewayEnv());
    const std::vector<std::string> gatewayKeys = { "GATEWAY_DRIVER_MODE", "GATEWAY_DRIVER_DIR", "GATEWAY_DRIVER_TIMEOUT_MS",
        "GATEWAY_CORE_INGRESS", "GATEWAY_CORE_INGRESS_CHANNEL", "GATEWAY_CORE_RESPONSE_CHANNEL", "CORE_AUTH_CREDENTIAL",
        "GATEWAY_TREASURY_CREDENTIAL", "GATEWAY_ALLOW_TREASURY_LANE", "GATEWAY_INSTANCE_ID", "GATEWAY_HTTP_BIND",
        "GATEWAY_ADMIN_BIND", "GATEWAY_IO_THREADS", "GATEWAY_IDLE", "GATEWAY_COMMAND_RING", "GATEWAY_MAX_INFLIGHT",
        "GATEWAY_REQUEST_TIMEOUT_MS", "GATEWAY_MAX_BODY_BYTES", "GATEWAY_MAX_CONNECTIONS", "GATEWAY_PRINCIPAL_RATE",
        "GATEWAY_PRINCIPAL_BURST", "GATEWAY_QUERY_RATE", "GATEWAY_QUERY_BURST", "GATEWAY_QUERY_MIN_INTERVAL_MS",
        "GATEWAY_BULK_CANCEL_MAX", "GATEWAY_READY_STALE_MS", "GATEWAY_READY_TIMEOUT_STREAK", "GATEWAY_AUTH_MODES",
        "GATEWAY_ALLOW_DEV_AUTH", "GATEWAY_API_KEYS_FILE", "GATEWAY_JWT_SECRET_FILE", "GATEWAY_TOKEN_CACHE_TTL_MS",
        "GATEWAY_TOKEN_STALE_MS", "GATEWAY_HASH_THREADS", "GATEWAY_HASH_QUEUE", "GATEWAY_REGISTER_RATE",
        "GATEWAY_REGISTER_BURST", "GATEWAY_LOGIN_RATE", "GATEWAY_LOGIN_BURST", "GATEWAY_AUTH_SOURCE_RATE",
        "GATEWAY_TRUSTED_PROXIES", "GATEWAY_CLIENT_IP_HEADER", "GATEWAY_CORS_ORIGINS", "GATEWAY_PG_URL",
        "GATEWAY_PG_HISTORY_POOL", "GATEWAY_PG_AUTH_POOL", "GATEWAY_PG_STATEMENT_TIMEOUT_MS", "GATEWAY_PG_QUEUE",
        "GATEWAY_HISTORY_LIMIT_DEFAULT", "GATEWAY_HISTORY_LIMIT_MAX", "GATEWAY_HISTORY_RETRY_AFTER_MS",
        "GATEWAY_HISTORY_BUSY_RETRY_AFTER_MS", "GATEWAY_HISTORY_LAG_RETRY_AFTER_MS", "GATEWAY_FAUCET_MAX_AMOUNT", "GATEWAY_FAUCET_RATE",
        "GATEWAY_FAUCET_BURST", "GATEWAY_DUTY_WATCHDOG_MS", "GATEWAY_STOP_TIMEOUT_MS", "GATEWAY_STATUS_INTERVAL_MS", "GATEWAY_EMBEDDED_RETRY_MS",
        "GATEWAY_RECONNECT_DELAY_MS", "GATEWAY_REGISTER_RESEND_MS", "GATEWAY_TOKEN_LOOKUP_RATE", "GATEWAY_TOKEN_LOOKUP_BURST",
        "GATEWAY_TOKEN_LOOKUP_INFLIGHT", "GATEWAY_PG_RETRY_MS", "GATEWAY_PG_SCHEMA_TIMEOUT_MS", "GATEWAY_SOURCE_IPV6_PREFIX", "GATEWAY_MONEY_PG_URL",
        "GATEWAY_PG_MONEY_POOL", "GATEWAY_ENVIRONMENT_ID", "GATEWAY_EDGE_READY_SOURCE_RATE",
        "GATEWAY_EDGE_READY_SOURCE_BURST" };
    for (const std::string &key : gatewayKeys)
    {
        CHECK_MSG(nullptr != recordOf(r, key), key + " is not recorded");
    }
    const SettingRecord *inflight = recordOf(r, "GATEWAY_MAX_INFLIGHT");
    CHECK(nullptr != inflight && "4096" == inflight->value && "default" == inflight->source);
    const SettingRecord *mode = recordOf(r, "GATEWAY_DRIVER_MODE");
    CHECK(nullptr != mode && "embedded" == mode->value && "set" == mode->source);

    const auto s = st(streamEnv());
    for (const char *key : { "STREAM_DRIVER_MODE", "AERON_DIR", "STREAM_DRIVER_TIMEOUT_MS", "STREAM_INSTANCE_ID",
             "STREAM_WS_BIND", "STREAM_ADMIN_BIND", "STREAM_IO_THREADS", "STREAM_IDLE", "STREAM_COMMAND_RING",
             "STREAM_MAX_CONNECTIONS", "STREAM_AUTH_MODES", "STREAM_PG_AUTH_POOL", "STREAM_BALANCE_STREAM",
             "STREAM_EVENT_WINDOW", "STREAM_REPLAY_PAGE", "STREAM_GAP_BUFFER_EVENTS", "STREAM_QUERY_RATE",
             "STREAM_QUERY_BURST", "STREAM_USER_LINGER_MS", "STREAM_HEAD_PROBE_MS", "STREAM_READY_STALE_MS",
             "STREAM_HEARTBEAT_MS", "STREAM_WS_QUEUE_MESSAGES", "STREAM_WS_QUEUE_BYTES",
             "STREAM_WS_QUEUE_TOTAL_BYTES", "STREAM_WS_AUTH_TIMEOUT_MS",
             "STREAM_WS_PING_MS", "STREAM_WS_IDLE_MS", "STREAM_DUTY_WATCHDOG_MS", "STREAM_STOP_TIMEOUT_MS",
             "STREAM_RECONNECT_DELAY_MS", "STREAM_REGISTER_RESEND_MS", "STREAM_MAX_PENDING_HEADERS",
             "STREAM_SOURCE_MAX_CONNECTIONS",
             "STREAM_SOURCE_MAX_PENDING", "STREAM_SOURCE_IPV6_PREFIX", "STREAM_USER_MAX_CONNECTIONS",
             "STREAM_ANON_MAX_CONNECTIONS", "STREAM_ANON_WS_QUEUE_MESSAGES", "STREAM_ANON_WS_QUEUE_BYTES",
             "STREAM_TOKEN_LOOKUP_RATE", "STREAM_TOKEN_LOOKUP_BURST", "STREAM_TRUSTED_PROXIES",
             "STREAM_CLIENT_IP_HEADER", "STREAM_ENVIRONMENT_ID" })
    {
        CHECK_MSG(nullptr != recordOf(s, key), std::string(key) + " is not recorded");
    }
}

TEST(secrets_are_recorded_redacted)
{
    const auto r = gw(with(gatewayEnv(), { { "GATEWAY_AUTH_MODES", "demo" },
        { "GATEWAY_PG_URL", "postgresql://gw:hunter2@db:5432/gateway" } }));
    CHECK_MSG(r.ok(), joined(r.errors));
    for (const SettingRecord &rec : r.records)
    {
        CHECK_MSG(std::string::npos == rec.value.find(SECRET_HEX), rec.name + " leaks the credential secret");
        CHECK_MSG(std::string::npos == rec.value.find("hunter2"), rec.name + " leaks the PG password");
    }
    const SettingRecord *cred = recordOf(r, "CORE_AUTH_CREDENTIAL");
    CHECK(nullptr != cred && "7:GATEWAY:(redacted)" == cred->value);
}

TEST(rate_and_list_helpers)
{
    CHECK(parseRate("50/s").has_value() && 1000 == parseRate("50/s")->periodMs);
    CHECK(parseRate("10/min").has_value() && 60'000 == parseRate("10/min")->periodMs);
    for (const std::string bad : { "50", "0/s", "-1/s", "50/h", "/s", "50/", "5.5/s", "50 /s" })
    {
        CHECK_MSG(!parseRate(bad).has_value(), bad);
    }
    CHECK(splitList("a,b").has_value() && 2 == splitList("a,b")->size());
    CHECK(!splitList("a,,b").has_value());
    CHECK(!splitList("").has_value());
}

// Source pending/accepted caps and a user cap each retain part of the global connection pool for other clients.
TEST(stream_connection_fairness_settings)
{
    const auto d = st(streamEnv());
    CHECK_MSG(d.ok(), joined(d.errors));
    CHECK(64 == d.settings.sourceMaxConnections && 8 == d.settings.sourceMaxPendingConnections);
    CHECK(64 == d.settings.sourceV6PrefixBits && 8 == d.settings.userMaxConnections);
    CHECK(256 == d.settings.maxPendingHeaders);
    CHECK(7 == st(with(streamEnv(), { { "STREAM_MAX_PENDING_HEADERS", "7" } })).settings.maxPendingHeaders);
    onlyProblem(st(with(streamEnv(), { { "STREAM_MAX_PENDING_HEADERS", "2000" } })),
        "STREAM_MAX_PENDING_HEADERS", "must be below STREAM_MAX_CONNECTIONS");
    const auto r = st(with(streamEnv(), { { "STREAM_SOURCE_MAX_CONNECTIONS", "32" },
        { "STREAM_SOURCE_MAX_PENDING", "4" }, { "STREAM_SOURCE_IPV6_PREFIX", "56" },
        { "STREAM_USER_MAX_CONNECTIONS", "6" } }));
    CHECK_MSG(r.ok(), joined(r.errors));
    CHECK(32 == r.settings.sourceMaxConnections && 4 == r.settings.sourceMaxPendingConnections);
    CHECK(56 == r.settings.sourceV6PrefixBits && 6 == r.settings.userMaxConnections);
    onlyProblem(st(with(streamEnv(), { { "STREAM_SOURCE_MAX_CONNECTIONS", "2000" } })),
        "STREAM_SOURCE_MAX_CONNECTIONS", "must be below STREAM_MAX_CONNECTIONS");
    onlyProblem(st(with(streamEnv(), { { "STREAM_SOURCE_MAX_PENDING", "64" } })),
        "STREAM_SOURCE_MAX_PENDING", "must be below STREAM_SOURCE_MAX_CONNECTIONS");
    onlyProblem(st(with(streamEnv(), { { "STREAM_SOURCE_IPV6_PREFIX", "129" } })), "STREAM_SOURCE_IPV6_PREFIX");
    onlyProblem(st(with(streamEnv(), { { "STREAM_USER_MAX_CONNECTIONS", "2000" } })),
        "STREAM_USER_MAX_CONNECTIONS", "must be below STREAM_MAX_CONNECTIONS");
}

// Every process names its trusted proxies: unset is refused by name, never read as "no proxy". oe-gateway and oe-stream
// bind their public listener to loopback only, behind a same-host TLS terminator, so `none` (the TCP peer is the client)
// is refused as well: their peer is always that terminator.
TEST(trusted_proxies_are_required_and_never_none_behind_loopback)
{
    onlyProblem(gw(with(gatewayEnv(), {}, { "GATEWAY_TRUSTED_PROXIES" })), "GATEWAY_TRUSTED_PROXIES",
        "is required (no default)");
    onlyProblem(gw(with(gatewayEnv(), { { "GATEWAY_TRUSTED_PROXIES", "" } })), "GATEWAY_TRUSTED_PROXIES",
        "is required (no default)");
    onlyProblem(gw(with(gatewayEnv(), { { "GATEWAY_TRUSTED_PROXIES", "none" } })), "GATEWAY_TRUSTED_PROXIES: none is refused",
        "GATEWAY_HTTP_BIND binds a loopback address");
    onlyProblem(gw(with(gatewayEnv(), { { "GATEWAY_TRUSTED_PROXIES", "none,127.0.0.1" } })), "GATEWAY_TRUSTED_PROXIES",
        "'none' is not an IP address");
    onlyProblem(st(with(streamEnv(), {}, { "STREAM_TRUSTED_PROXIES" })), "STREAM_TRUSTED_PROXIES",
        "is required (no default)");
    onlyProblem(st(with(streamEnv(), { { "STREAM_TRUSTED_PROXIES", "none" } })), "STREAM_TRUSTED_PROXIES: none is refused",
        "STREAM_WS_BIND binds a loopback address");
    const auto g = gw(with(gatewayEnv(), { { "GATEWAY_TRUSTED_PROXIES", "127.0.0.1,10.0.0.0/8" } }));
    CHECK_MSG(g.ok() && 2 == g.settings.trustedProxies.size(), joined(g.errors));
    const SettingRecord *rec = recordOf(g, "GATEWAY_TRUSTED_PROXIES");
    CHECK(nullptr != rec && "127.0.0.1,10.0.0.0/8" == rec->value && "set" == rec->source);
    const auto s = st(streamEnv());
    CHECK_MSG(s.ok() && 1 == s.settings.trustedProxies.size(), joined(s.errors));
}

TEST(stream_token_lookup_settings)
{
    const auto d = st(streamEnv());
    CHECK_MSG(d.ok(), joined(d.errors));
    CHECK(60 == d.settings.tokenLookupRate.count && 60'000 == d.settings.tokenLookupRate.periodMs &&
        20 == d.settings.tokenLookupBurst);
    CHECK(1 == d.settings.trustedProxies.size() && "X-Forwarded-For" == d.settings.clientIpHeader);
    const auto r = st(with(streamEnv(), { { "STREAM_TOKEN_LOOKUP_RATE", "2/s" },
        { "STREAM_TOKEN_LOOKUP_BURST", "3" }, { "STREAM_TRUSTED_PROXIES", "127.0.0.1,2001:db8::/32" },
        { "STREAM_CLIENT_IP_HEADER", "CF-Connecting-IP" } }));
    CHECK_MSG(r.ok(), joined(r.errors));
    CHECK(2 == r.settings.tokenLookupRate.count && 1000 == r.settings.tokenLookupRate.periodMs &&
        3 == r.settings.tokenLookupBurst);
    CHECK(2 == r.settings.trustedProxies.size() && "CF-Connecting-IP" == r.settings.clientIpHeader);
    onlyProblem(st(with(streamEnv(), { { "STREAM_TOKEN_LOOKUP_RATE", "2" } })), "STREAM_TOKEN_LOOKUP_RATE");
    onlyProblem(st(with(streamEnv(), { { "STREAM_TOKEN_LOOKUP_BURST", "0" } })), "STREAM_TOKEN_LOOKUP_BURST");
    onlyProblem(st(with(streamEnv(), { { "STREAM_TRUSTED_PROXIES", "127.0.0.1/33" } })),
        "STREAM_TRUSTED_PROXIES");
    onlyProblem(st(with(streamEnv(), { { "STREAM_CLIENT_IP_HEADER", "X Forwarded" } })),
        "STREAM_CLIENT_IP_HEADER");
}

// The anonymous (engine status only) connections: a cap with a default, a share of STREAM_MAX_CONNECTIONS (at or above
// it the boot is refused), and the small outbound bound of such a connection.
TEST(stream_anonymous_settings)
{
    const auto d = st(streamEnv());
    CHECK_MSG(d.ok(), joined(d.errors));
    CHECK(500 == d.settings.anonMaxConnections);
    CHECK(8 == d.settings.anonQueueMessages);
    CHECK(65'536 == d.settings.anonQueueBytes);
    const auto r = st(with(streamEnv(), { { "STREAM_ANON_MAX_CONNECTIONS", "10" }, { "STREAM_ANON_WS_QUEUE_MESSAGES", "4" },
                                          { "STREAM_ANON_WS_QUEUE_BYTES", "4096" } }));
    CHECK_MSG(r.ok(), joined(r.errors));
    CHECK(10 == r.settings.anonMaxConnections && 4 == r.settings.anonQueueMessages && 4096 == r.settings.anonQueueBytes);
    onlyProblem(st(with(streamEnv(), { { "STREAM_ANON_MAX_CONNECTIONS", "0" } })), "STREAM_ANON_MAX_CONNECTIONS");
    onlyProblem(st(with(streamEnv(), { { "STREAM_ANON_WS_QUEUE_MESSAGES", "x" } })), "STREAM_ANON_WS_QUEUE_MESSAGES");
    onlyProblem(st(with(streamEnv(), { { "STREAM_ANON_MAX_CONNECTIONS", "2000" } })), "STREAM_ANON_MAX_CONNECTIONS",
        "must be below STREAM_MAX_CONNECTIONS");
    onlyProblem(st(with(streamEnv(), { { "STREAM_MAX_CONNECTIONS", "100" }, { "STREAM_MAX_PENDING_HEADERS", "50" } })),
        "STREAM_ANON_MAX_CONNECTIONS", "must be below STREAM_MAX_CONNECTIONS (100)");
    const auto small = st(with(streamEnv(), { { "STREAM_MAX_CONNECTIONS", "100" }, { "STREAM_ANON_MAX_CONNECTIONS", "99" },
        { "STREAM_MAX_PENDING_HEADERS", "50" } }));
    CHECK_MSG(small.ok(), joined(small.errors));
}

// The engine status feed's settings: node endpoint lists (unset = no node polled, that block all null), the poll, its
// timeout, the rate cap and the body bound, each a setting with a default; a malformed list is named.
TEST(stream_engine_settings)
{
    const auto d = st(streamEnv());
    CHECK_MSG(d.ok(), joined(d.errors));
    CHECK(d.settings.coreNodeEndpoints.empty());
    CHECK(d.settings.meNodeEndpoints.empty());
    CHECK(1000 == d.settings.enginePollMs);
    CHECK(500 == d.settings.enginePollTimeoutMs);
    CHECK(1000 == d.settings.engineFrameMinMs);
    CHECK(1'048'576 == d.settings.engineMaxBodyBytes);
    const auto r = st(with(streamEnv(), { { "STREAM_CORE_NODE_ENDPOINTS", "0@10.0.0.1:9306,1@10.0.0.2:9306,2@node-c:9306" },
                                          { "STREAM_ME_NODE_ENDPOINTS", "0@10.0.1.1:9006" },
                                          { "STREAM_ENGINE_POLL_MS", "250" },
                                          { "STREAM_ENGINE_POLL_TIMEOUT_MS", "200" },
                                          { "STREAM_ENGINE_FRAME_MIN_MS", "2000" } }));
    CHECK_MSG(r.ok(), joined(r.errors));
    CHECK(3 == r.settings.coreNodeEndpoints.size());
    CHECK(1 == r.settings.meNodeEndpoints.size());
    if (3 == r.settings.coreNodeEndpoints.size())
    {
        CHECK(0 == r.settings.coreNodeEndpoints[0].memberId);
        CHECK("10.0.0.1" == r.settings.coreNodeEndpoints[0].host);
        CHECK(9306 == r.settings.coreNodeEndpoints[0].port);
        CHECK("node-c" == r.settings.coreNodeEndpoints[2].host);
        CHECK(2 == r.settings.coreNodeEndpoints[2].memberId);
    }
    CHECK(250 == r.settings.enginePollMs);
    CHECK(2000 == r.settings.engineFrameMinMs);
    for (const std::string bad : { "0@h:0", "0@h:65536", "x@h:1", "-1@h:1", "0@:9306", "0h:9306", "0@h", "0@h:1,", "0@h:1,0@g:2",
             "0@h:1,,1@g:2" })
    {
        onlyProblem(st(with(streamEnv(), { { "STREAM_CORE_NODE_ENDPOINTS", bad } })), "STREAM_CORE_NODE_ENDPOINTS");
    }
    onlyProblem(st(with(streamEnv(), { { "STREAM_ME_NODE_ENDPOINTS", "" } })), "STREAM_ME_NODE_ENDPOINTS");
    onlyProblem(st(with(streamEnv(), { { "STREAM_ENGINE_POLL_MS", "0" } })), "STREAM_ENGINE_POLL_MS");
    onlyProblem(st(with(streamEnv(), { { "STREAM_ENGINE_FRAME_MIN_MS", "-5" } })), "STREAM_ENGINE_FRAME_MIN_MS");
    // an IPv6 literal is written in brackets; the host is the address without them
    const auto v6 = st(with(streamEnv(), { { "STREAM_CORE_NODE_ENDPOINTS", "0@[::1]:9090,1@[fd00::2]:9091" } }));
    CHECK_MSG(v6.ok(), joined(v6.errors));
    if (2 == v6.settings.coreNodeEndpoints.size())
    {
        CHECK_MSG("::1" == v6.settings.coreNodeEndpoints[0].host,
            "IPv6 host kept its brackets: " + v6.settings.coreNodeEndpoints[0].host);
        CHECK(9090 == v6.settings.coreNodeEndpoints[0].port);
        CHECK("fd00::2" == v6.settings.coreNodeEndpoints[1].host);
    }
    for (const std::string bad : { "0@::1:9090", "0@[::1]9090", "0@[]:9090", "0@[::1:9090" })
    {
        onlyProblem(st(with(streamEnv(), { { "STREAM_CORE_NODE_ENDPOINTS", bad } })), "STREAM_CORE_NODE_ENDPOINTS");
    }
    // a request timeout at or above the poll interval: rounds would run back to back (refused, not silently accepted)
    onlyProblem(st(with(streamEnv(), { { "STREAM_ENGINE_POLL_MS", "250" } })), "STREAM_ENGINE_POLL_TIMEOUT_MS");
    onlyProblem(st(with(streamEnv(), { { "STREAM_ENGINE_POLL_MS", "500" }, { "STREAM_ENGINE_POLL_TIMEOUT_MS", "500" } })),
        "STREAM_ENGINE_POLL_TIMEOUT_MS");
}

// The machine of each node: optional, configured per member id of the matching endpoint list, every bad form named.
TEST(stream_node_machines)
{
    const std::pair<const std::string, std::string> coreNodes{ "STREAM_CORE_NODE_ENDPOINTS", "0@a:1,1@b:1,2@c:1" };
    const std::pair<const std::string, std::string> meNodes{ "STREAM_ME_NODE_ENDPOINTS", "0@d:1" };
    const auto unset = st(with(streamEnv(), { coreNodes }));
    CHECK_MSG(unset.ok(), joined(unset.errors));
    for (const NodeEndpoint &n : unset.settings.coreNodeEndpoints)
    {
        CHECK(!n.machine);
    }
    // matched by member id, not by position; node 1 has no entry
    const auto r = st(with(streamEnv(), { coreNodes, meNodes,
                                          { "STREAM_CORE_NODE_MACHINES", "2@;;;zone_c,0@e2-standard-2;2;8192;europe-west1-b" },
                                          { "STREAM_ME_NODE_MACHINES", "0@" + std::string(63, 'x') + ";4096;67108864;" } }));
    CHECK_MSG(r.ok(), joined(r.errors));
    if (3 == r.settings.coreNodeEndpoints.size() && 1 == r.settings.meNodeEndpoints.size())
    {
        const auto &zero = r.settings.coreNodeEndpoints[0].machine;
        CHECK(zero && "e2-standard-2" == zero->type.value_or("") && 2 == zero->vcpu.value_or(0) &&
            8192 == zero->memoryMiB.value_or(0) && "europe-west1-b" == zero->zone.value_or(""));
        CHECK(!r.settings.coreNodeEndpoints[1].machine);
        const auto &two = r.settings.coreNodeEndpoints[2].machine;
        CHECK(two && !two->type && !two->vcpu && !two->memoryMiB && "zone_c" == two->zone.value_or(""));
        const auto &me = r.settings.meNodeEndpoints[0].machine;
        CHECK(me && 63 == me->type.value_or("").size() && 4096 == me->vcpu.value_or(0) &&
            67'108'864 == me->memoryMiB.value_or(0) && !me->zone);
    }
    else
    {
        CHECK_MSG(false, "the endpoint lists were not read");
    }
    for (const std::string &bad : std::vector<std::string>{ "", "0", "@t;1;1;z", "x@t;1;1;z", "-1@t;1;1;z", "0@", "0@;;;",
             "0@t;1;1", "0@t;1;1;z;", "0@t;1;1;z,", "0@t;1;1;z,,1@t;1;1;z", "0@t;0;1;z", "0@t;4097;1;z", "0@t;-1;1;z",
             "0@t;2x;1;z", "0@t;1;0;z", "0@t;1;67108865;z", "0@t;1;99999999999999999999;z", "0@a b;1;1;z", "0@t;1;1;z\"",
             "0@t;1;1;a/b", "0@" + std::string(64, 'x') + ";1;1;z", "0@t;1;1;" + std::string(64, 'z') })
    {
        onlyProblem(st(with(streamEnv(), { coreNodes, { "STREAM_CORE_NODE_MACHINES", bad } })), "STREAM_CORE_NODE_MACHINES");
    }
    onlyProblem(st(with(streamEnv(), { coreNodes, { "STREAM_CORE_NODE_MACHINES", "0@t;1;1;z,0@u;1;1;z" } })),
        "STREAM_CORE_NODE_MACHINES", "member id 0 named twice");
    // a member id the matching endpoint list does not have; the other engine's list does not count
    onlyProblem(st(with(streamEnv(), { coreNodes, { "STREAM_CORE_NODE_MACHINES", "3@t;1;1;z" } })),
        "STREAM_CORE_NODE_MACHINES", "member id 3 is not in STREAM_CORE_NODE_ENDPOINTS");
    onlyProblem(st(with(streamEnv(), { coreNodes, meNodes, { "STREAM_ME_NODE_MACHINES", "1@t;1;1;z" } })),
        "STREAM_ME_NODE_MACHINES", "member id 1 is not in STREAM_ME_NODE_ENDPOINTS");
    onlyProblem(st(with(streamEnv(), { { "STREAM_CORE_NODE_MACHINES", "0@t;1;1;z" } })), "STREAM_CORE_NODE_MACHINES",
        "is not in STREAM_CORE_NODE_ENDPOINTS");
    // a bad endpoint list is the one problem: there are no member ids to check the machines against
    onlyProblem(st(with(streamEnv(), { { "STREAM_CORE_NODE_ENDPOINTS", "0@a" }, { "STREAM_CORE_NODE_MACHINES", "0@t;1;1;z" } })),
        "STREAM_CORE_NODE_ENDPOINTS");
}

// <P>_IDLE: exactly busy_spin, backoff or sleep (cluster-tools' parser); unset = backoff, recorded as the default; the
// old `busy`, an unknown word, another case and an empty value are each the one problem, naming the key and the words.
TEST(idle_mode_gateway_and_stream)
{
    const std::vector<std::pair<std::string, std::function<ParseResult<CommonSettings>(
        const std::map<std::string, std::string> &)>>> roles = {
        { "GATEWAY_IDLE",
            [](const std::map<std::string, std::string> &e) {
                const auto r = gw(e);
                return ParseResult<CommonSettings>{ r.settings.common, r.errors, r.records, r.known };
            } },
        { "STREAM_IDLE",
            [](const std::map<std::string, std::string> &e) {
                const auto r = st(e);
                return ParseResult<CommonSettings>{ r.settings.common, r.errors, r.records, r.known };
            } },
    };
    for (const auto &[key, parse] : roles)
    {
        const auto base = "GATEWAY_IDLE" == key ? gatewayEnv() : streamEnv();
        const auto unset = parse(base);
        CHECK_MSG(unset.ok(), key + joined(unset.errors));
        CHECK_MSG(IdleMode::BACKOFF == unset.settings.idle, key + " unset is not backoff");
        const SettingRecord *def = recordOf(unset, key);
        CHECK_MSG(nullptr != def && "backoff" == def->value && "default" == def->source, key + " default not recorded");
        for (const auto &[word, mode] : std::vector<std::pair<std::string, IdleMode>>{
                 { "busy_spin", IdleMode::BUSY_SPIN }, { "backoff", IdleMode::BACKOFF }, { "sleep", IdleMode::SLEEP } })
        {
            const auto r = parse(with(base, { { key, word } }));
            CHECK_MSG(r.ok(), key + "=" + word + joined(r.errors));
            CHECK_MSG(mode == r.settings.idle, key + "=" + word + " parsed to another mode");
            const SettingRecord *rec = recordOf(r, key);
            CHECK_MSG(nullptr != rec && word == rec->value && "set" == rec->source, key + "=" + word + " not recorded");
        }
        for (const std::string bad : { "busy", "spin", "", "Sleep", " sleep", "backoff ", "busy-spin" })
        {
            const auto r = parse(with(base, { { key, bad } }));
            onlyProblem(r, key, "must be exactly busy_spin, backoff or sleep (unset = backoff), got '" + bad + "'");
        }
    }
}

// The policy the duty thread takes per mode, and the embedded driver's options carrying the same mode.
TEST(idle_mode_duty_policy_and_embedded_driver)
{
    CHECK(rt::FORWARDER_IDLE == dutyIdlePolicy(IdleMode::BACKOFF)); // the policy of every release before the mode
    const rt::IdlePolicy sleep = dutyIdlePolicy(IdleMode::SLEEP);
    CHECK(0 == sleep.spins && 0 == sleep.yields && 1'000'000L == sleep.parkNs && !sleep.busySpin);
    const rt::IdlePolicy spin = dutyIdlePolicy(IdleMode::BUSY_SPIN);
    CHECK(spin.busySpin && 0 == spin.parkNs);
    ProcessIdentity id;
    id.processName = "oe-stream";
    id.dirPrefix = "oe-stream-";
    id.instanceKey = "STREAM_INSTANCE_ID";
    for (const IdleMode mode : { IdleMode::BUSY_SPIN, IdleMode::BACKOFF, IdleMode::SLEEP })
    {
        CommonSettings c;
        c.idle = mode;
        const rt::EmbeddedDriverOptions o = embeddedDriverOptions(id, c);
        CHECK_MSG(mode == o.idleMode, std::string("driver options lost the mode ") + rt::idleModeName(mode));
        CHECK("oe-stream" == o.processName && "oe-stream-" == o.dirPrefix && "STREAM_INSTANCE_ID" == o.instanceKey);
    }
    // the default of the options is the default of the setting: an unset <P>_IDLE leaves the driver at Aeron's own
    CHECK(rt::EmbeddedDriverOptions{}.idleMode == CommonSettings{}.idle);
    CHECK(std::string("sleep-ns") == rt::driverIdleFor(IdleMode::SLEEP).strategy);
}
