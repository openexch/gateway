// oe-marketdata T0: the settings (every required key, every invalid form, the expected market set), the book side
// over the engine's golden egress bytes (golden output frames, the chain rule, stale and heal), the frame shapes the
// simulator and the UI parse, the egress templates dropped unread, readiness on the expected set and the admin routes
// of the role.
//
// Golden output frames live in tests/golden/marketdata/<name>.json, one frame per file, byte for byte. GW_MD_GOLDEN_WRITE=1
// rewrites them from this build (review the diff before committing).
#include <algorithm>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <map>
#include <memory>
#include <regex>
#include <set>
#include <sstream>
#include <string>
#include <vector>

#include <boost/json.hpp>

#include "Check.h"
#include "cluster_tools/adapters/sbe/ForwarderCodec.h"
#include "cluster_tools/archive/FramePeek.h"
#include "gateway/common/Admin.h"
#include "gateway/common/Readiness.h"

#include "BookCore.h"
#include "JournalSources.h"
#include "MarketDataSettings.h"
#include "MarketHistory.h"
#include "MdLiveRig.h"

// the engines' golden corpus of the verified cluster-tools tree (GoldenMatch.java)
#include "golden_frames.inc"

using namespace openexchange::gateway;
using namespace openexchange::gateway::marketdata;
namespace rt = cluster_tools::runtime;
namespace json = boost::json;

namespace {

const std::string SECRET_HEX = "00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff";

rt::DirProbe probe()
{
    rt::DirProbe p;
    p.isDirectory = [](const std::string &d) { return "/run/oe" == d || "/dev/shm/aeron-host" == d; };
    p.isWritable = [](const std::string &d) { return "/run/oe" == d; };
    return p;
}

std::map<std::string, std::string> mdEnv()
{
    return {
        { "MD_DRIVER_MODE", "embedded" },
        { "MD_DRIVER_DIR", "/run/oe" },
        { "MD_INSTANCE_ID", "1" },
        { "MD_ME_CLUSTER_ADDRESSES", "10.0.0.1,10.0.0.2,10.0.0.3" },
        { "MD_ME_PORT_BASE", "9000" },
        { "CLUSTER_PORT_STRIDE", "100" },
        { "MD_ME_EGRESS_ENDPOINT", "10.0.0.9:9091" },
        { "ME_AUTH_CREDENTIAL", "11:GATEWAY:" + SECRET_HEX },
        { "MD_ME_JOURNAL_ARCHIVES", "10.0.0.2:8010,10.0.0.3:8010,10.0.0.1:8010" },
        { "MD_JOURNAL_CONTROL_STREAM", "10" },
        { "MD_JOURNAL_STREAM", "4100" },
        { "MD_JOURNAL_CHANNEL", "aeron:ipc" },
        { "MD_REPLAY_STREAM", "4300" },
        { "MD_JOURNAL_MTU", "8192" },
        { "MD_LOCAL_HOST", "10.0.0.9" },
        { "MD_PUBLIC_BIND", "0.0.0.0:8083" },
        { "MD_ADMIN_BIND", "127.0.0.1:9183" },
        { "MD_TRUSTED_PROXIES", "none" },
        { "MD_PG_URL", "postgresql://10.0.0.20/oe_marketdata" },
        { "MD_PG_USER", "oe_marketdata_writer" },
        { "MD_PG_PASSWORD_FILE", "/etc/oe/md-pg-password" },
        { "MD_CORS_ORIGINS", "none" },
        { "MD_EXPECTED_MARKETS", "1,2,3" },
    };
}

ParseResult<MarketDataSettings> md(const std::map<std::string, std::string> &env)
{
    return parseMarketDataSettings(MapEnvironment(env), probe());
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

bool hasLine(const std::vector<std::string> &errors, const std::string &prefix)
{
    for (const std::string &e : errors)
    {
        if (0 == e.rfind(prefix, 0))
        {
            return true;
        }
    }
    return false;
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

// ---- hand-built ME frames (order schema id 1 v14, the layouts the library's codec static_asserts). The `timestamp`
// argument is the frame's sentAtUs in milliseconds: the frame carries it in microseconds plus 999 (a sub-millisecond
// part the rendered timestamp keeps: every frame time is epoch microseconds); clusterTimeUs closes the root block.
constexpr std::int64_t SUB_MS_US = 999;

template<typename T>
void put(std::vector<std::uint8_t> &b, std::size_t at, T v)
{
    std::memcpy(b.data() + at, &v, sizeof v);
}

struct L
{
    std::int64_t price;
    std::int64_t quantity;
    std::int32_t orders;
};

std::vector<std::uint8_t> snapshot(std::int32_t market, std::int64_t version, std::int64_t timestamp,
    const std::vector<L> &bids, const std::vector<L> &asks)
{
    std::vector<std::uint8_t> b(8 + 44 + 4 + 20 * bids.size() + 4 + 20 * asks.size(), 0);
    put<std::uint16_t>(b, 0, 44);
    put<std::uint16_t>(b, 2, 22);
    put<std::uint16_t>(b, 4, 1);
    put<std::uint16_t>(b, 6, 14);
    put<std::int32_t>(b, 8, market);
    put<std::int64_t>(b, 12, timestamp * 1000 + SUB_MS_US);
    put<std::int64_t>(b, 20, version - 2);
    put<std::int64_t>(b, 28, version - 1);
    put<std::int64_t>(b, 36, version);
    put<std::int64_t>(b, 44, timestamp * 1000); // clusterTimeUs
    std::size_t at = 52;
    for (const auto *side : { &bids, &asks })
    {
        put<std::uint16_t>(b, at, 20);
        put<std::uint16_t>(b, at + 2, static_cast<std::uint16_t>(side->size()));
        at += 4;
        for (const L &l : *side)
        {
            put<std::int64_t>(b, at, l.price);
            put<std::int64_t>(b, at + 8, l.quantity);
            put<std::int32_t>(b, at + 16, l.orders);
            at += 20;
        }
    }
    return b;
}

struct C
{
    std::int64_t price;
    std::int64_t quantity;
    std::int32_t orders;
    std::uint8_t side;   // 0 BID, 1 ASK
    std::uint8_t update; // 0 NEW, 1 UPDATE, 2 DELETE
};

std::vector<std::uint8_t> delta(std::int32_t market, std::int64_t from, std::int64_t to, std::int64_t timestamp,
    const std::vector<C> &changes)
{
    std::vector<std::uint8_t> b(8 + 52 + 4 + 22 * changes.size(), 0);
    put<std::uint16_t>(b, 0, 52);
    put<std::uint16_t>(b, 2, 25);
    put<std::uint16_t>(b, 4, 1);
    put<std::uint16_t>(b, 6, 14);
    put<std::int32_t>(b, 8, market);
    put<std::int64_t>(b, 12, timestamp * 1000 + SUB_MS_US);
    put<std::int64_t>(b, 20, to);
    put<std::int64_t>(b, 28, to);
    put<std::int64_t>(b, 36, to);
    put<std::int64_t>(b, 44, from);
    put<std::int64_t>(b, 52, timestamp * 1000); // clusterTimeUs
    std::size_t at = 60;
    put<std::uint16_t>(b, at, 22);
    put<std::uint16_t>(b, at + 2, static_cast<std::uint16_t>(changes.size()));
    at += 4;
    for (const C &c : changes)
    {
        put<std::int64_t>(b, at, c.price);
        put<std::int64_t>(b, at + 8, c.quantity);
        put<std::int32_t>(b, at + 16, c.orders);
        b[at + 20] = c.side;
        b[at + 21] = c.update;
        at += 22;
    }
    return b;
}

// The ladder JAVA_BOOK_DELTA_80 applies to: market 3 at its fromVersion, 20 bids 13.80..13.99 and 20 asks
// 15.80..15.99, the levels the delta deletes.
constexpr std::int64_t DELTA80_FROM = 0x0000'0200'0000'0001LL;
std::vector<std::uint8_t> delta80Base()
{
    std::vector<L> bids;
    std::vector<L> asks;
    for (int i = 0; i < 20; ++i)
    {
        bids.push_back({ 1'399'000'000LL - i * 1'000'000LL, 500'000'000LL + i, 2 + i });
        asks.push_back({ 1'580'000'000LL + i * 1'000'000LL, 700'000'000LL + i, 3 + i });
    }
    return snapshot(3, DELTA80_FROM, 1'700'000'000'444LL, bids, asks);
}

// ---- a client as the duty thread sees it

struct Captured
{
    std::string text;
    FrameType type;
};

class TestOutlet final : public Outlet
{
public:
    bool offer(const Frame &f) override
    {
        frames.push_back({ *f.text, f.type });
        return true;
    }
    void resyncBegins() override { resyncs++; }
    std::vector<Captured> frames;
    int resyncs = 0;
};

constexpr std::int64_t MS = 1'000'000LL;

struct Rig
{
    explicit Rig(std::vector<int> expected = { 1, 2, 3 }) :
        core(BookCoreSettings{ std::move(expected), MarketDataReadyBounds{ 10'000, 15'000 } }, stats,
            [] { return std::int64_t{ 1'700'000'009'999'123LL }; }) // the wall clock, epoch microseconds
    {
    }
    std::shared_ptr<TestOutlet> client(std::uint64_t id, int market)
    {
        auto o = std::make_shared<TestOutlet>();
        core.open(id, o);
        if (0 != market)
        {
            core.subscribe(id, market, now);
        }
        return o;
    }
    void egress(const std::vector<std::uint8_t> &frame, std::int64_t frameTerm = 1, std::int64_t sessionTerm = 1)
    {
        core.onEgress(frame.data(), frame.size(), frameTerm, sessionTerm, now);
    }
    Status status() const
    {
        Status s;
        core.fillStatus(s);
        s.driverConnected = true;
        return s;
    }
    MdStats stats;
    BookCore core;
    std::int64_t now = 1'000 * MS;
};

std::string goldenDir()
{
    return GW_MD_GOLDEN_DIR;
}

// Compares a produced frame with tests/golden/marketdata/<name>.json (or writes it with GW_MD_GOLDEN_WRITE=1).
void golden(const std::string &name, const std::string &produced)
{
    const std::string path = goldenDir() + "/" + name + ".json";
    const char *write = std::getenv("GW_MD_GOLDEN_WRITE");
    if (nullptr != write && 0 == std::strcmp(write, "1"))
    {
        std::ofstream(path, std::ios::binary) << produced << "\n";
        return;
    }
    std::ifstream in(path, std::ios::binary);
    std::stringstream buffer;
    buffer << in.rdbuf();
    std::string want = buffer.str();
    if (!want.empty() && '\n' == want.back())
    {
        want.pop_back();
    }
    CHECK_MSG(in.is_open(), "golden file missing: " + path);
    CHECK_MSG(want == produced, "golden mismatch " + name + ":\n  want " + want + "\n  got  " + produced);
}

json::object parsed(const std::string &text)
{
    return json::parse(text).as_object();
}

// The chain a client keeps: a fresh snapshot sets its version, a stale snapshot ends the chain, a delta must start at
// the version held while the chain is live.
struct ChainModel
{
    bool live = false;
    std::int64_t version = 0;
    bool brokenServed = false;
    void see(const Captured &c)
    {
        if (FrameType::BOOK_SNAPSHOT == c.type)
        {
            const json::object o = parsed(c.text);
            live = nullptr == o.if_contains("stale");
            version = o.at("bookVersion").as_int64();
        }
        else if (FrameType::BOOK_DELTA == c.type)
        {
            const json::object o = parsed(c.text);
            if (!live || o.at("fromVersion").as_int64() != version)
            {
                brokenServed = true;
            }
            version = o.at("bookVersion").as_int64();
        }
    }
};

std::vector<Captured> since(const std::shared_ptr<TestOutlet> &o, std::size_t from)
{
    return std::vector<Captured>(o->frames.begin() + static_cast<std::ptrdiff_t>(from), o->frames.end());
}

// Every frame a rig produces over the golden inputs (the shape rows read these).
std::vector<Captured> sampleFrames()
{
    Rig rig;
    auto client = rig.client(1, 3);
    rig.egress(JAVA_CLUSTER_HEARTBEAT_V13);
    rig.egress(delta80Base());
    rig.egress(JAVA_BOOK_DELTA_80);
    rig.egress(JAVA_BOOK_SNAPSHOT_20x20);
    rig.egress(JAVA_BOOK_SNAPSHOT_EMPTY);
    rig.core.ping(1);
    rig.core.badRequest(1, "unknown action 'x'");
    std::vector<Captured> out = client->frames;
    // the trade side: the handshake TICKERS, the initial state, a flush and a TICKERS change
    mdlive::LiveRig live;
    live.egress(JAVA_CLUSTER_HEARTBEAT_V13);
    live.egress(JAVA_BOOK_SNAPSHOT_20x20);
    live.start(mdlive::seedTrades());
    auto c = live.open(1);
    live.core.subscribe(1, 3, live.now);
    live.live(mdlive::trade(105, 3, 1'500'200'000'000, 5'000'000, true, mdlive::T0 + 100'000));
    live.cycle(25);
    live.cycle(1000);
    for (const mdlive::Seen &f : c->frames)
    {
        out.push_back({ f.text, f.type });
    }
    return out;
}

}

// ---------------------------------------------------------------- settings

TEST(md_describe_lists_its_settings_and_interfaces)
{
    const Description d = marketDataDescription();
    CHECK(std::find(d.settings.begin(), d.settings.end(), "MD_PG_URL") != d.settings.end());
    CHECK(std::find(d.settings.begin(), d.settings.end(), "ME_AUTH_CREDENTIAL") != d.settings.end());
    auto external = mdEnv();
    external["MD_DRIVER_MODE"] = "external";
    external["AERON_DIR"] = "/dev/shm/aeron-host";
    external.erase("MD_DRIVER_DIR");
    checkSettingsList(d.settings, { mdEnv(), external }, [](const auto &env) { return md(env); });
    const std::string json = marketDataDescribeJson();
    const std::string j = std::to_string(cluster_tools::archive::JOURNAL_SCHEMA_VERSION);
    const std::string o = std::to_string(cluster_tools::sbe_adapter::forwarder_codec::MATCH_VERSION);
    CHECK_MSG(std::string::npos != json.find("],\"provides\":{\"market-history-db\":" +
        std::to_string(MARKET_HISTORY_SCHEMA_VERSION) + "},\"requires\":{\"me-journal\":[" + j + "," + j +
        "],\"order-wire\":[" + o + "," + o + "]}}"), json);
    CHECK(1 == MARKET_HISTORY_SCHEMA_VERSION && 2 == cluster_tools::archive::JOURNAL_SCHEMA_VERSION &&
        14 == cluster_tools::sbe_adapter::forwarder_codec::MATCH_VERSION);
}

TEST(md_settings_defaults)
{
    const auto p = md(mdEnv());
    CHECK_MSG(p.ok(), joined(p.errors));
    const MarketDataSettings &s = p.settings;
    CHECK(s.common.driverMode == DriverMode::EMBEDDED && s.common.driverTimeoutMs == 10'000);
    CHECK(s.meIngress == "0=10.0.0.1:9002,1=10.0.0.2:9102,2=10.0.0.3:9202");
    CHECK((s.expectedMarkets == std::vector<int>{ 1, 2, 3 }));
    CHECK(s.egressStaleMs == 10'000 && s.bookStaleMs == 15'000 && s.historyStaleMs == 5000 && s.sendStallMs == 5000 &&
        s.sourceProbeMs == 10'000);
    CHECK(s.tradeFlushMs == 20 && s.tickersIntervalMs == 1000);
    CHECK(s.pendingTrades == 65'536 && s.commitBatch == 512 && s.commitIntervalMs == 50);
    CHECK(s.recentTrades == 50 && s.candleHistory == 200 && s.candlesLimitMax == 500);
    CHECK(s.wsMaxConnections == 4096 && s.maxPendingHeaders == 256 && s.sourceMaxConnections == 64 &&
        s.sourceMaxPendingConnections == 8 &&
        s.wsQueueBytes == 524'288 && s.wsUnwritableCloseMs == 30'000 && s.wsIdleMs == 60'000 &&
        s.wsMaxFrame == 65'536);
    CHECK(s.corsOrigins.empty());
    // the public port's budgets: the gateway's defaults (GATEWAY_LOGIN_RATE and GATEWAY_PRINCIPAL_RATE pairs)
    CHECK(s.connectRate.count == 10 && s.connectRate.periodMs == 1000 && s.connectBurst == 20);
    CHECK(s.messageRate.count == 50 && s.messageRate.periodMs == 1000 && s.messageBurst == 100);
    CHECK(s.trustedProxies.empty() && "X-Forwarded-For" == s.clientIpHeader && 64 == s.sourceV6PrefixBits);
    const SettingRecord *queue = recordOf(p.records, "MD_WS_QUEUE_BYTES");
    CHECK(nullptr != queue && "524288" == queue->value && "default" == queue->source);
    const SettingRecord *cred = recordOf(p.records, "ME_AUTH_CREDENTIAL");
    CHECK(nullptr != cred && std::string::npos == cred->value.find(SECRET_HEX));
    const auto client = meClientSettings(s);
    CHECK(client.responseChannel == "aeron:udp?endpoint=10.0.0.9:9091");
    // a stride of 0 is one member per address: every member on the same port
    auto env = mdEnv();
    env["CLUSTER_PORT_STRIDE"] = "0";
    CHECK(md(env).settings.meIngress == "0=10.0.0.1:9002,1=10.0.0.2:9002,2=10.0.0.3:9002");
}

// Every ME journal archive source presents the encoded ME_AUTH_CREDENTIAL (the 38-byte cluster-kit v1 frame of the
// GATEWAY key) at archive connect: the ME settlement journal archive admits only readers its members list in
// SETTLEMENT_JOURNAL_READER_KEY_IDS. One config per archive, in MD_ME_JOURNAL_ARCHIVES order.
TEST(md_journal_sources_carry_reader_credential)
{
    const auto p = md(mdEnv());
    CHECK_MSG(p.ok(), joined(p.errors));
    const MarketDataSettings &s = p.settings;
    const std::vector<std::uint8_t> encoded = s.meCredentials.encode();
    CHECK(38 == encoded.size());
    std::vector<std::uint8_t> secret;
    for (std::size_t i = 0; i + 1 < SECRET_HEX.size(); i += 2)
    {
        secret.push_back(static_cast<std::uint8_t>(std::stoul(SECRET_HEX.substr(i, 2), nullptr, 16)));
    }
    CHECK(std::search(encoded.begin(), encoded.end(), secret.begin(), secret.end()) != encoded.end());
    const auto configs = meJournalSourceConfigs(s);
    CHECK(3 == configs.size());
    const std::vector<std::string> endpoints{ "10.0.0.2:8010", "10.0.0.3:8010", "10.0.0.1:8010" };
    for (std::size_t i = 0; i < configs.size() && i < endpoints.size(); ++i)
    {
        CHECK_MSG(configs[i].identity.endpoint == endpoints[i], configs[i].identity.endpoint);
        CHECK_MSG(configs[i].credentials == encoded, "source " + std::to_string(i) + " lacks the reader credential");
        CHECK(configs[i].identity.controlStreamId == 10 && configs[i].identity.journalStreamId == 4100 &&
            configs[i].replayStreamId == 4300 && configs[i].localHost == "10.0.0.9");
    }
}

// MD_IDLE: exactly busy_spin, backoff or sleep; unset = backoff; `busy` and any other word refused (invalid setting).
TEST(md_settings_idle_mode)
{
    const auto unset = md(mdEnv());
    CHECK(unset.ok() && IdleMode::BACKOFF == unset.settings.common.idle);
    const SettingRecord *def = recordOf(unset.records, "MD_IDLE");
    CHECK(nullptr != def && "backoff" == def->value && "default" == def->source);
    for (const auto &[word, mode] : std::vector<std::pair<std::string, IdleMode>>{
             { "busy_spin", IdleMode::BUSY_SPIN }, { "backoff", IdleMode::BACKOFF }, { "sleep", IdleMode::SLEEP } })
    {
        auto env = mdEnv();
        env["MD_IDLE"] = word;
        const auto p = md(env);
        CHECK_MSG(p.ok(), word + joined(p.errors));
        CHECK_MSG(mode == p.settings.common.idle, word);
        const SettingRecord *rec = recordOf(p.records, "MD_IDLE");
        CHECK_MSG(nullptr != rec && word == rec->value && "set" == rec->source, word);
    }
    for (const std::string bad : { "busy", "spin", "", "Backoff" })
    {
        auto env = mdEnv();
        env["MD_IDLE"] = bad;
        const auto p = md(env);
        CHECK_MSG(1 == p.errors.size(), "MD_IDLE=" + bad + joined(p.errors));
        CHECK_MSG(hasLine(p.errors, "invalid setting: MD_IDLE") && std::string::npos != joined(p.errors).find(
            "must be exactly busy_spin, backoff or sleep (unset = backoff), got '" + bad + "'"), joined(p.errors));
    }
}

// MD_ENVIRONMENT_ID: the environment GET /ready/edge names; a DNS label, unset is "".
TEST(md_settings_environment_id)
{
    CHECK(md(mdEnv()).settings.common.environmentId.empty());
    auto env = mdEnv();
    env["MD_ENVIRONMENT_ID"] = "demo";
    const auto ok = md(env);
    CHECK_MSG(ok.ok() && "demo" == ok.settings.common.environmentId, joined(ok.errors));
    env["MD_ENVIRONMENT_ID"] = "Demo";
    const auto bad = md(env);
    CHECK_MSG(!bad.ok() && hasLine(bad.errors, "invalid setting: MD_ENVIRONMENT_ID") &&
            std::string::npos != joined(bad.errors).find("must be a DNS label"),
        joined(bad.errors));
}

// An archive names a wrong credential 3 s after the proof: a shorter archive timeout reports a timeout instead.
TEST(md_archive_timeout_leaves_room_for_a_refused_credential)
{
    const auto p = md(mdEnv());
    CHECK_MSG(p.ok(), joined(p.errors));
    CHECK(5000 == p.settings.archiveTimeoutMs && 10'000 == p.settings.common.dutyWatchdogMs);
    auto env = mdEnv();
    env["MD_DUTY_WATCHDOG_MS"] = "5000";
    CHECK(hasLine(md(env).errors, "invalid setting: MD_ARCHIVE_TIMEOUT_MS: 5000 is not below MD_DUTY_WATCHDOG_MS (5000)"));
}

TEST(md_settings_required_keys)
{
    const std::vector<std::string> required = { "MD_DRIVER_MODE", "MD_DRIVER_DIR", "MD_INSTANCE_ID",
        "MD_ME_CLUSTER_ADDRESSES", "MD_ME_PORT_BASE", "CLUSTER_PORT_STRIDE", "MD_ME_EGRESS_ENDPOINT",
        "ME_AUTH_CREDENTIAL", "MD_ME_JOURNAL_ARCHIVES", "MD_JOURNAL_CONTROL_STREAM", "MD_JOURNAL_STREAM",
        "MD_JOURNAL_CHANNEL", "MD_REPLAY_STREAM", "MD_JOURNAL_MTU", "MD_LOCAL_HOST", "MD_PUBLIC_BIND", "MD_ADMIN_BIND",
        "MD_PG_URL", "MD_PG_USER", "MD_PG_PASSWORD_FILE", "MD_CORS_ORIGINS", "MD_EXPECTED_MARKETS", "MD_TRUSTED_PROXIES" };
    for (const std::string &key : required)
    {
        auto env = mdEnv();
        env.erase(key);
        const auto p = md(env);
        if ("MD_PUBLIC_BIND" == key)
        {
            CHECK_MSG(!p.ok() && hasLine(p.errors, "missing setting: MD_PUBLIC_BIND"),
                "service started without MD_PUBLIC_BIND");
            continue;
        }
        CHECK_MSG(!p.ok() && hasLine(p.errors, "missing setting: " + key), key + ":" + joined(p.errors));
    }
    // external mode: AERON_DIR is required there
    auto env = mdEnv();
    env.erase("MD_DRIVER_DIR");
    env["MD_DRIVER_MODE"] = "external";
    const auto ext = md(env);
    CHECK_MSG(hasLine(ext.errors, "missing setting: AERON_DIR"), joined(ext.errors));
    // nothing at all: every required key in one pass, each named
    const auto none = md({});
    for (const char *key : { "MD_DRIVER_MODE", "MD_INSTANCE_ID", "MD_PUBLIC_BIND", "MD_ADMIN_BIND",
             "MD_EXPECTED_MARKETS", "ME_AUTH_CREDENTIAL", "MD_PG_URL", "MD_CORS_ORIGINS", "MD_TRUSTED_PROXIES" })
    {
        CHECK_MSG(hasLine(none.errors, std::string("missing setting: ") + key), std::string(key) + ":" + joined(none.errors));
    }
    for (const std::string &e : none.errors)
    {
        CHECK_MSG(0 == e.rfind("missing setting: ", 0) || 0 == e.rfind("invalid setting: ", 0), e);
    }
}

TEST(md_settings_invalid_forms)
{
    const std::vector<std::pair<std::pair<std::string, std::string>, std::string>> cases = {
        { { "MD_EXPECTED_MARKETS", "1,65" }, "invalid setting: MD_EXPECTED_MARKETS" },
        { { "MD_EXPECTED_MARKETS", "0" }, "invalid setting: MD_EXPECTED_MARKETS" },
        { { "MD_EXPECTED_MARKETS", "1,1" }, "invalid setting: MD_EXPECTED_MARKETS" },
        { { "MD_EXPECTED_MARKETS", "1,,2" }, "invalid setting: MD_EXPECTED_MARKETS" },
        { { "MD_EXPECTED_MARKETS", "btc" }, "invalid setting: MD_EXPECTED_MARKETS" },
        { { "MD_DRIVER_TIMEOUT_MS", "2999" }, "invalid setting: MD_DRIVER_TIMEOUT_MS" },
        { { "MD_DRIVER_TIMEOUT_MS", "60001" }, "invalid setting: MD_DRIVER_TIMEOUT_MS" },
        { { "ME_AUTH_CREDENTIAL", "11:FORWARDER:" + SECRET_HEX }, "invalid setting: ME_AUTH_CREDENTIAL: ME credential "
            "class must be GATEWAY" },
        { { "ME_AUTH_CREDENTIAL", "11:GATEWAY:00" }, "invalid setting: ME_AUTH_CREDENTIAL" },
        { { "MD_PUBLIC_BIND", "0.0.0.0:0" }, "invalid setting: MD_PUBLIC_BIND" },
        { { "MD_ADMIN_BIND", "127.0.0.1:0" }, "invalid setting: MD_ADMIN_BIND" },
        { { "MD_ADMIN_BIND", "127.0.0.1:8083" }, "invalid setting: MD_ADMIN_BIND" },
        { { "MD_ME_EGRESS_ENDPOINT", "0.0.0.0:9091" }, "invalid setting: MD_ME_EGRESS_ENDPOINT" },
        { { "MD_ME_CLUSTER_ADDRESSES", "10.0.0.1,0.0.0.0" }, "invalid setting: MD_ME_CLUSTER_ADDRESSES" },
        { { "MD_ME_PORT_BASE", "x" }, "invalid setting: MD_ME_PORT_BASE" },
        { { "CLUSTER_PORT_STRIDE", "-1" }, "invalid setting: CLUSTER_PORT_STRIDE" },
        { { "MD_ME_INGRESS_CHANNEL", "aeron:udp?term-length=64k" }, "invalid setting: MD_ME_INGRESS_CHANNEL" },
        { { "MD_CORS_ORIGINS", "example.com" }, "invalid setting: MD_CORS_ORIGINS" },
        { { "MD_PG_URL", "mysql://x/y" }, "invalid setting: MD_PG_URL" },
        { { "MD_PG_URL", "postgresql://db:54x2/y" }, "invalid setting: MD_PG_URL" },
        { { "MD_PG_STATEMENT_TIMEOUT_MS", "715827883" }, "invalid setting: MD_PG_STATEMENT_TIMEOUT_MS" },
        { { "MD_PG_PASSWORD_FILE", "relative/path" }, "invalid setting: MD_PG_PASSWORD_FILE" },
        { { "MD_WS_QUEUE_BYTES", "0" }, "invalid setting: MD_WS_QUEUE_BYTES" },
        { { "MD_BOOK_STALE_MS", "15s" }, "invalid setting: MD_BOOK_STALE_MS" },
        { { "MD_RECENT_TRADES", "1001" }, "invalid setting: MD_RECENT_TRADES: at most 1000" },
        { { "MD_TYPO_SETTING", "1" }, "invalid setting: MD_TYPO_SETTING" },
        { { "MD_JOURNAL_MTU", "100" }, "invalid setting: MD_JOURNAL_MTU" },
        { { "AERON_DIR", "/dev/shm/aeron-host" }, "invalid setting: AERON_DIR" },
        { { "MD_RATE_CONNECT", "10" }, "invalid setting: MD_RATE_CONNECT" },
        { { "MD_RATE_MESSAGE", "0/s" }, "invalid setting: MD_RATE_MESSAGE" },
        { { "MD_RATE_MESSAGE_BURST", "0" }, "invalid setting: MD_RATE_MESSAGE_BURST" },
        { { "MD_SOURCE_MAX_CONNECTIONS", "4096" },
            "invalid setting: MD_SOURCE_MAX_CONNECTIONS: (4096) must be below MD_WS_MAX_CONNECTIONS (4096)" },
        { { "MD_SOURCE_MAX_PENDING", "64" },
            "invalid setting: MD_SOURCE_MAX_PENDING: (64) must be below MD_SOURCE_MAX_CONNECTIONS (64)" },
        { { "MD_TRUSTED_PROXIES", "10.0.0.0/33" }, "invalid setting: MD_TRUSTED_PROXIES" },
        { { "MD_TRUSTED_PROXIES", "" }, "missing setting: MD_TRUSTED_PROXIES" },
        { { "MD_TRUSTED_PROXIES", "none,10.0.0.1" }, "invalid setting: MD_TRUSTED_PROXIES" },
        { { "MD_MAX_PENDING_HEADERS", "4096" },
            "invalid setting: MD_MAX_PENDING_HEADERS: (4096) must be below MD_WS_MAX_CONNECTIONS (4096)" },
        { { "MD_TRUSTED_PROXIES", "10.0.0.1,,10.0.0.2" }, "invalid setting: MD_TRUSTED_PROXIES" },
        { { "MD_CLIENT_IP_HEADER", "X Forwarded" }, "invalid setting: MD_CLIENT_IP_HEADER" },
        { { "MD_SOURCE_IPV6_PREFIX", "129" }, "invalid setting: MD_SOURCE_IPV6_PREFIX" },
    };
    for (const auto &c : cases)
    {
        auto env = mdEnv();
        env[c.first.first] = c.first.second;
        const auto p = md(env);
        CHECK_MSG(!p.ok() && hasLine(p.errors, c.second), c.first.first + "=" + c.first.second + ":" + joined(p.errors));
    }
    auto env = mdEnv();
    env["MD_CORS_ORIGINS"] = "https://openexchange.dev,http://localhost:5173";
    env["MD_RATE_CONNECT"] = "30/min";
    env["MD_SOURCE_MAX_CONNECTIONS"] = "32";
    env["MD_SOURCE_MAX_PENDING"] = "4";
    env["MD_TRUSTED_PROXIES"] = "10.0.0.0/8,2001:db8::/32";
    env["MD_CLIENT_IP_HEADER"] = "CF-Connecting-IP";
    const auto ok = md(env);
    CHECK_MSG(ok.ok() && 2 == ok.settings.corsOrigins.size(), joined(ok.errors));
    CHECK(30 == ok.settings.connectRate.count && 60'000 == ok.settings.connectRate.periodMs &&
        32 == ok.settings.sourceMaxConnections && 4 == ok.settings.sourceMaxPendingConnections &&
        2 == ok.settings.trustedProxies.size() && "CF-Connecting-IP" == ok.settings.clientIpHeader);
}

// MD_TRUSTED_PROXIES is required. `none` (the TCP peer is the client) starts only on a public listener clients reach
// directly; on a loopback MD_PUBLIC_BIND every peer is a same-host proxy and `none` is refused.
TEST(md_trusted_proxies_none_only_off_loopback)
{
    auto env = mdEnv();
    env.erase("MD_TRUSTED_PROXIES");
    const auto unset = md(env);
    CHECK_MSG(!unset.ok() && hasLine(unset.errors, "missing setting: MD_TRUSTED_PROXIES"), joined(unset.errors));
    for (const std::string bind : { "127.0.0.1:8083", "localhost:8083", "127.0.0.2:8083", "[::1]:8083" })
    {
        env = mdEnv();
        env["MD_PUBLIC_BIND"] = bind;
        const auto refused = md(env);
        CHECK_MSG(1 == refused.errors.size() &&
                hasLine(refused.errors, "invalid setting: MD_TRUSTED_PROXIES: none is refused because MD_PUBLIC_BIND "
                    "binds a loopback address"),
            bind + ":" + joined(refused.errors));
        env["MD_TRUSTED_PROXIES"] = "127.0.0.1";
        const auto proxied = md(env);
        CHECK_MSG(proxied.ok() && 1 == proxied.settings.trustedProxies.size(), bind + ":" + joined(proxied.errors));
    }
    for (const std::string bind : { "0.0.0.0:8083", "10.0.0.9:8083", "[::]:8083" })
    {
        env = mdEnv();
        env["MD_PUBLIC_BIND"] = bind;
        const auto direct = md(env);
        CHECK_MSG(direct.ok() && direct.settings.trustedProxies.empty(), bind + ":" + joined(direct.errors));
        const SettingRecord *rec = recordOf(direct.records, "MD_TRUSTED_PROXIES");
        CHECK(nullptr != rec && "none" == rec->value && "set" == rec->source);
    }
}

// ---------------------------------------------------------------- the book

TEST(md_book_golden_frames)
{
    Rig rig;
    auto client = rig.client(1, 3);
    CHECK(3 == client->frames.size());
    golden("subscription_confirmed", client->frames[0].text);
    golden("book_snapshot_no_snapshot", client->frames[1].text);
    golden("error_history_unavailable", client->frames[2].text);

    rig.egress(JAVA_CLUSTER_HEARTBEAT_V13);
    CHECK(3 == client->frames.size()); // a heartbeat is no frame
    rig.egress(delta80Base());
    rig.egress(JAVA_BOOK_DELTA_80);
    rig.egress(JAVA_BOOK_SNAPSHOT_20x20);
    rig.egress(JAVA_BOOK_SNAPSHOT_EMPTY);
    CHECK(7 == client->frames.size());
    if (7 == client->frames.size())
    {
        golden("book_snapshot_base", client->frames[3].text);
        golden("book_delta_80", client->frames[4].text);
        golden("book_snapshot_20x20", client->frames[5].text);
        golden("book_snapshot_empty", client->frames[6].text);
    }
    rig.core.ping(1);
    golden("pong", client->frames.back().text);
    rig.core.badRequest(1, "unknown action 'x'");
    golden("error_bad_request", client->frames.back().text);
    CHECK(1 == rig.stats.heartbeats.load() && 3 == rig.stats.snapshots.load() && 1 == rig.stats.deltas.load());
}

TEST(md_book_chain_break_marks_stale)
{
    Rig rig;
    auto client = rig.client(1, 3);
    rig.egress(JAVA_CLUSTER_HEARTBEAT_V13);
    ChainModel chain;
    std::int64_t v = 100;
    rig.egress(snapshot(3, v, 1'700'000'000'000LL, { { 100'000'000, 1, 1 } }, { { 200'000'000, 1, 1 } }));
    for (int round = 0; round < 2; ++round)
    {
        const std::size_t before = client->frames.size();
        // a delta on the chain: sent
        rig.egress(delta(3, v, v + 1, 1'700'000'000'001LL, { { 100'000'000, 2, 2, 0, 1 } }));
        // a delta with a wrong fromVersion: the chain breaks, the book goes stale
        rig.egress(delta(3, v + 5, v + 6, 1'700'000'000'002LL, { { 100'000'000, 3, 3, 0, 1 } }));
        CHECK(MdBookState::BROKEN == rig.core.bookState(3, rig.now));
        // more deltas while broken: never sent
        rig.egress(delta(3, v + 6, v + 7, 1'700'000'000'003LL, { { 100'000'000, 4, 4, 0, 1 } }));
        rig.egress(delta(3, v + 7, v + 8, 1'700'000'000'004LL, { { 100'000'000, 5, 5, 0, 1 } }));
        const std::vector<Captured> got = since(client, before);
        bool staleSeen = false;
        for (const Captured &c : got)
        {
            staleSeen = staleSeen ||
                (FrameType::BOOK_SNAPSHOT == c.type && std::string::npos != c.text.find("\"stale\":true"));
        }
        CHECK_MSG(staleSeen, "no stale snapshot after the break, round " + std::to_string(round));
        // the next snapshot clears it
        v += 20;
        rig.egress(snapshot(3, v, 1'700'000'000'010LL, { { 100'000'000, 9, 1 } }, { { 200'000'000, 1, 1 } }));
        CHECK(MdBookState::FRESH == rig.core.bookState(3, rig.now));
        CHECK(FrameType::BOOK_SNAPSHOT == client->frames.back().type &&
            std::string::npos == client->frames.back().text.find("stale"));
    }
    for (const Captured &c : client->frames)
    {
        chain.see(c);
    }
    CHECK_MSG(!chain.brokenServed, "book served across a version break");
    CHECK(2 == rig.stats.breaks.load());
}

TEST(md_session_end_resets_books)
{
    Rig rig;
    auto client = rig.client(1, 3);
    rig.egress(JAVA_CLUSTER_HEARTBEAT_V13);
    rig.egress(JAVA_BOOK_SNAPSHOT_20x20);
    CHECK(MdBookState::FRESH == rig.core.bookState(3, rig.now));
    const std::size_t before = client->frames.size();
    rig.core.onSessionEnd(rig.now);
    const auto got = since(client, before);
    CHECK(1 == got.size() && std::string::npos != got[0].text.find("\"bids\":[],\"asks\":[]") &&
        std::string::npos != got[0].text.find("\"stale\":true"));
    CHECK(MdBookState::NO_SNAPSHOT == rig.core.bookState(3, rig.now));
    // a book frame of an ended term never reaches the ladder
    rig.core.onSessionUp(rig.now);
    rig.egress(JAVA_BOOK_SNAPSHOT_20x20, 4, 5);
    CHECK(1 == rig.stats.staleTerm.load() && MdBookState::NO_SNAPSHOT == rig.core.bookState(3, rig.now));
}

TEST(md_catalog_market_ids)
{
    auto env = mdEnv();
    env["MD_EXPECTED_MARKETS"] = "1,6,64";
    const auto p = md(env);
    CHECK_MSG(p.ok(), joined(p.errors));
    CHECK((p.settings.expectedMarkets == std::vector<int>{ 1, 6, 64 }));
    Rig rig(p.settings.expectedMarkets);
    const MarketDataReadyBounds bounds{ 10'000, 15'000 };
    auto client = rig.client(1, 64);
    rig.core.onSessionUp(rig.now);
    rig.egress(JAVA_CLUSTER_HEARTBEAT_V13);
    for (const int id : { 1, 6, 63, 65 })
    {
        rig.egress(snapshot(id, 10, 1, {}, {}));
    }
    CHECK(2 == rig.stats.foreignMarket.load());
    CHECK(!failing(marketDataBookConditions(rig.status(), rig.now, bounds)).empty());
    CHECK(MdBookState::FRESH == rig.core.bookState(6, rig.now));
    CHECK(MdBookState::NO_SNAPSHOT == rig.core.bookState(64, rig.now));
    rig.egress(snapshot(64, 20, 2, { { 100'000'000, 1, 1 } }, {}));
    CHECK(failing(marketDataBookConditions(rig.status(), rig.now, bounds)).empty());
    rig.egress(delta(64, 20, 21, 3, { { 100'000'000, 2, 2, 0, 1 } }));
    CHECK(!client->frames.empty() && FrameType::BOOK_DELTA == client->frames.back().type &&
        64 == parsed(client->frames.back().text).at("marketId").as_int64());
    rig.core.onSessionEnd(rig.now);
    CHECK(MdBookState::NO_SNAPSHOT == rig.core.bookState(64, rig.now));
    CHECK(!rig.status().mdMarkets[63].ladderOk);
    CHECK(!client->frames.empty() && client->frames.back().text.find("\"stale\":true") != std::string::npos);
}

TEST(md_expected_set)
{
    Rig rig; // expected 1,2,3
    auto a = rig.client(1, 3);
    auto b = rig.client(2, 4); // refused: not served
    CHECK_MSG(!b->frames.empty() && std::string::npos != b->frames.back().text.find("UNKNOWN_MARKET"),
        "subscribe to market 4 was not refused");
    rig.egress(JAVA_CLUSTER_HEARTBEAT_V13);
    const std::uint64_t snapshots = rig.stats.snapshots.load();
    rig.egress(snapshot(6, 50, 1'700'000'000'000LL, { { 100'000'000, 1, 1 } }, {}));
    rig.egress(snapshot(4, 50, 1'700'000'000'000LL, { { 100'000'000, 1, 1 } }, {}));
    CHECK(2 == rig.stats.foreignMarket.load());
    CHECK(snapshots == rig.stats.snapshots.load() && 0 == rig.stats.breaks.load());
    CHECK(!rig.status().mdMarkets[3].ladderOk);
    bool served = false;
    for (const auto &o : { a, b })
    {
        for (const Captured &c : o->frames)
        {
            if (FrameType::BOOK_SNAPSHOT == c.type || FrameType::BOOK_DELTA == c.type)
            {
                const json::object f = parsed(c.text);
                const json::value &m = f.at("marketId");
                served = served || (m.is_int64() && (4 == m.as_int64() || 6 == m.as_int64()));
            }
        }
    }
    CHECK_MSG(!served, "book served for a market outside the expected set");
}

TEST(md_egress_templates_dropped_unread)
{
    Rig rig;
    auto client = rig.client(1, 3);
    const std::size_t before = client->frames.size();
    // a 26 (TradeExecutionBatch: user and order ids) moves the dropped counter and nothing else
    rig.egress(JAVA_TRADE_EXECUTION_BATCH_3);
    {
        std::uint64_t others = rig.stats.snapshots.load() + rig.stats.deltas.load() + rig.stats.foreignMarket.load() +
            rig.stats.malformedNoMarket.load() + rig.stats.heartbeats.load() + rig.stats.schemaRefused.load() +
            rig.stats.staleTerm.load() + rig.stats.breaks.load();
        for (std::size_t i = 0; i < rig.stats.dropped.size(); ++i)
        {
            others += 2 == i ? 0 : rig.stats.dropped[i].load();
        }
        CHECK_MSG(1 == rig.stats.dropped[2].load() && 0 == others && client->frames.size() == before,
            "non-market template was decoded: 26");
    }
    rig.egress(JAVA_ORDER_STATUS_BATCH);
    CHECK(1 == rig.stats.dropped[2].load()); // 26
    CHECK(1 == rig.stats.dropped[1].load()); // 24
    CHECK(client->frames.size() == before);
    CHECK(0 == rig.stats.snapshots.load() && 0 == rig.stats.deltas.load() && 0 == rig.stats.foreignMarket.load() &&
        0 == rig.stats.malformedNoMarket.load() && 0 == rig.stats.heartbeats.load());
    // a book frame of another order-schema version is refused undecoded
    auto v11 = JAVA_BOOK_SNAPSHOT_20x20;
    put<std::uint16_t>(v11, 6, 11);
    rig.egress(v11);
    CHECK(1 == rig.stats.schemaRefused.load() && 0 == rig.stats.snapshots.load());
}

TEST(md_subscribe_order_and_actions)
{
    Rig rig;
    rig.egress(JAVA_CLUSTER_HEARTBEAT_V13);
    rig.egress(JAVA_BOOK_SNAPSHOT_20x20);
    auto o = rig.client(1, 3);
    CHECK(3 == o->frames.size());
    if (3 == o->frames.size())
    {
        CHECK(FrameType::SUBSCRIPTION_CONFIRMED == o->frames[0].type && FrameType::BOOK_SNAPSHOT == o->frames[1].type &&
            FrameType::ERROR == o->frames[2].type);
        CHECK(std::string::npos == o->frames[1].text.find("stale"));
        CHECK(o->frames[2].text.find("\"parts\":[\"tape\",\"candles\",\"ticker\"]") != std::string::npos);
    }
    rig.core.refresh(1, 3, rig.now);
    CHECK(5 == o->frames.size() && FrameType::BOOK_SNAPSHOT == o->frames[3].type);
    rig.core.refresh(1, 2, rig.now);
    CHECK(std::string::npos != o->frames.back().text.find("NOT_SUBSCRIBED"));
    // subscribe replaces the market: frames of the old market stop
    rig.core.subscribe(1, 2, rig.now);
    const std::size_t before = o->frames.size();
    rig.egress(JAVA_BOOK_SNAPSHOT_20x20);
    CHECK(o->frames.size() == before);
    rig.core.resync(1, rig.now);
    CHECK(1 == o->resyncs && FrameType::BOOK_SNAPSHOT == o->frames[before].type);
    rig.core.gone(1);
    CHECK(0 == rig.core.connections());
}

// ---------------------------------------------------------------- readiness

TEST(md_readiness_expected_set)
{
    Rig rig;
    MarketDataReadyBounds bounds{ 10'000, 15'000 };
    rig.core.onSessionUp(rig.now);
    rig.egress(JAVA_CLUSTER_HEARTBEAT_V13);
    // heartbeats only: me_session holds, book_fresh does not (no snapshot of any expected market)
    Status s = rig.status();
    CHECK(failing(marketDataSessionConditions(s, rig.now, bounds)).empty());
    CHECK_MSG((failing(marketDataBookConditions(s, rig.now, bounds)) == std::vector<std::string>{ "book_fresh" }),
        "ready with no market snapshot");
    // market 3 only: 1 and 2 are still no_snapshot
    rig.egress(JAVA_BOOK_SNAPSHOT_20x20);
    s = rig.status();
    CHECK(MdBookState::NO_SNAPSHOT == mdBookState(s.mdMarkets[0], s.mdLastMeFrameNs, rig.now, bounds));
    CHECK(!failing(marketDataBookConditions(s, rig.now, bounds)).empty());
    rig.egress(snapshot(1, 10, 1, { { 100'000'000, 1, 1 } }, {}));
    rig.egress(snapshot(2, 0x77, 1, {}, {})); // a versioned empty book
    s = rig.status();
    CHECK(failing(marketDataBookConditions(s, rig.now, bounds)).empty());
    // later: books with levels and no frame turn stale; the empty one stays fresh while heartbeats arrive
    rig.now += 16'000 * MS;
    rig.egress(JAVA_CLUSTER_HEARTBEAT_V13);
    rig.core.doWork(rig.now);
    s = rig.status();
    CHECK(MdBookState::STALE == mdBookState(s.mdMarkets[0], s.mdLastMeFrameNs, rig.now, bounds));
    CHECK(MdBookState::FRESH == mdBookState(s.mdMarkets[1], s.mdLastMeFrameNs, rig.now, bounds));
    CHECK(2 == rig.stats.booksStale.load());
    // the full /ready names the trade path this build does not have
    const auto all = failing(marketDataReadyConditions(s, rig.now, bounds));
    CHECK((all == std::vector<std::string>{ "book_fresh", "journal_attached", "journal_fresh", "history_writable" }));
    // no heartbeat for the stale time: no me_session
    rig.now += 11'000 * MS;
    s = rig.status();
    CHECK(!failing(marketDataSessionConditions(s, rig.now, bounds)).empty());
}

// An ME of another order schema version turns readiness red by name, its dropped templates included; nothing of its
// frames is read, and the first frame of this build's version clears it.
TEST(md_readiness_unknown_match_version)
{
    Rig rig;
    const MarketDataReadyBounds bounds{ 10'000, 15'000 };
    rig.core.onSessionUp(rig.now);
    rig.egress(JAVA_CLUSTER_HEARTBEAT_V13);
    CHECK(failing(marketDataSessionConditions(rig.status(), rig.now, bounds)).empty());
    for (const std::vector<std::uint8_t> &frame : { JAVA_CLUSTER_HEARTBEAT_V13, JAVA_ORDER_STATUS_BATCH, JAVA_BOOK_SNAPSHOT_20x20 })
    {
        auto v15 = frame;
        put<std::uint16_t>(v15, 6, 15);
        rig.egress(v15);
        const Status s = rig.status();
        CHECK(15 == s.mdUnknownVersion && 0 == rig.stats.snapshots.load());
        CHECK((failing(marketDataSessionConditions(s, rig.now, bounds)) == std::vector<std::string>{ "match_version" }));
        CHECK((failing(marketDataBookConditions(s, rig.now, bounds)) == std::vector<std::string>{ "match_version", "book_fresh" }));
        rig.egress(JAVA_CLUSTER_HEARTBEAT_V13);
        CHECK(failing(marketDataSessionConditions(rig.status(), rig.now, bounds)).empty());
    }
}

// Liveness under traffic: the ME sends a ClusterHeartbeat only after a second with no egress to any session, so while
// the market trades the heartbeats stop and the book frames are the liveness. Thirty seconds of book frames and no
// heartbeat (three times MD_EGRESS_STALE_MS) keep me_session, and an empty book stays fresh on them; then nothing at all
// for the stale time clears me_session.
TEST(md_readiness_book_frames_are_liveness)
{
    Rig rig;
    MarketDataReadyBounds bounds{ 10'000, 15'000 };
    rig.core.onSessionUp(rig.now);
    rig.egress(JAVA_CLUSTER_HEARTBEAT_V13);
    rig.egress(snapshot(2, 0x77, 1, {}, {})); // an empty book, quiet from here on
    for (int i = 0; i < 30; ++i)
    {
        rig.now += 1000 * MS;
        rig.egress(snapshot(1, 100 + i, 1, { { 100'000'000, 1, 1 } }, {}));
        rig.egress(snapshot(3, 200 + i, 1, { { 100'000'000, 1, 1 } }, {}));
        rig.core.doWork(rig.now);
    }
    Status s = rig.status();
    CHECK(1 == rig.stats.heartbeats.load() && rig.now - s.mdLastHeartbeatNs > bounds.egressStaleMs * MS);
    CHECK_MSG(failing(marketDataSessionConditions(s, rig.now, bounds)).empty(),
        "me_session lost under traffic with no heartbeat");
    CHECK_MSG(failing(marketDataBookConditions(s, rig.now, bounds)).empty(), "the empty book turned stale under traffic");
    // a book frame of an ended term is no liveness
    rig.now += 11'000 * MS;
    rig.egress(snapshot(1, 500, 1, { { 100'000'000, 1, 1 } }, {}), 1, 2);
    s = rig.status();
    CHECK_MSG(!failing(marketDataSessionConditions(s, rig.now, bounds)).empty(),
        "me_session held with no frame of the session for the stale time");
}

// ME egress paused with the session kept open: no book frame and no heartbeat for the stale time clears book_fresh and
// /ready/book (the pid lives); the next snapshots clear it, twice
TEST(md_readiness_egress_paused)
{
    Rig rig;
    MarketDataReadyBounds bounds{ 10'000, 15'000 };
    rig.core.onSessionUp(rig.now);
    for (int round = 0; round < 2; ++round)
    {
        rig.egress(JAVA_CLUSTER_HEARTBEAT_V13);
        rig.egress(snapshot(1, 10 + round, 1, { { 100'000'000, 1, 1 } }, {}));
        rig.egress(snapshot(2, 20 + round, 1, { { 100'000'000, 1, 1 } }, {}));
        rig.egress(snapshot(3, 30 + round, 1, { { 100'000'000, 1, 1 } }, {}));
        Status s = rig.status();
        CHECK(failing(marketDataBookConditions(s, rig.now, bounds)).empty());
        rig.now += 16'000 * MS; // paused: nothing arrives
        rig.core.doWork(rig.now);
        s = rig.status();
        const auto book = failing(marketDataBookConditions(s, rig.now, bounds));
        CHECK_MSG(std::find(book.begin(), book.end(), std::string("book_fresh")) != book.end() &&
                !failing(marketDataReadyConditions(s, rig.now, bounds)).empty(),
            "ready without a fresh book");
    }
}

// clients_served's input side: a book frame of a market with a subscriber marks an input; one with none does not; the
// mark goes with the last subscriber
TEST(md_input_mark)
{
    Rig rig;
    rig.egress(JAVA_CLUSTER_HEARTBEAT_V13);
    rig.egress(snapshot(1, 10, 1, { { 100'000'000, 1, 1 } }, {}));
    CHECK(-1 == rig.stats.inputMarkNs.load());
    auto o = rig.client(1, 3);
    rig.egress(JAVA_BOOK_SNAPSHOT_20x20);
    CHECK(rig.now == rig.stats.inputMarkNs.load());
    rig.now += 5 * MS;
    rig.egress(JAVA_BOOK_SNAPSHOT_20x20);
    CHECK(rig.now - 5 * MS == rig.stats.inputMarkNs.load()); // the oldest input not yet followed by a write
    rig.core.gone(1);
    CHECK(-1 == rig.stats.inputMarkNs.load());
}

TEST(md_admin_routes)
{
    AdminView v;
    v.role = Role::MARKETDATA;
    v.processName = "oe-marketdata";
    v.status.driverConnected = true;
    v.nowNs = 1000 * MS;
    v.watchdogMs = 5000;
    v.status.mdMarkets[0].expected = true;
    cluster_tools::runtime::HttpRequest r;
    r.method = "GET";
    r.path = "/ready/book";
    auto res = adminRoute(r, v);
    CHECK(503 == res.status && std::string::npos != res.body.find("\"me_session\",\"book_fresh\""));
    r.path = "/ready/session";
    res = adminRoute(r, v);
    CHECK(503 == res.status && std::string::npos != res.body.find("[\"me_session\"]"));
    r.path = "/metrics";
    res = adminRoute(r, v);
    CHECK(200 == res.status && std::string::npos != res.body.find("\nmd_ready 0\n") &&
        std::string::npos == res.body.find("wire_ignored_total"));
    r.path = "/health";
    res = adminRoute(r, v);
    CHECK(std::string::npos != res.body.find("\"books\":{\"1\":{\"state\":\"no_snapshot\""));
    CHECK(std::string::npos != res.body.find("\"halt\":null"));
}

// ---------------------------------------------------------------- frame shapes

TEST(md_frame_shapes)
{
    // the schema table of the market frames, every field with its JSON type; prices and quantities decimal strings
    const std::regex decimal("^-?[0-9]+(\\.[0-9]{1,8})?$");
    auto isNum = [](const json::object &o, const char *k) {
        return o.contains(k) && (o.at(k).is_int64() || o.at(k).is_uint64());
    };
    auto isDec = [&](const json::object &o, const char *k) {
        if (!o.contains(k) || !o.at(k).is_string())
        {
            return false;
        }
        const json::string &s = o.at(k).as_string();
        return std::regex_match(std::string(s.data(), s.size()), decimal);
    };
    std::set<std::string> types;
    for (const Captured &c : sampleFrames())
    {
        const json::object o = parsed(c.text);
        const std::string type(o.at("type").as_string().c_str());
        types.insert(type);
        if ("BOOK_SNAPSHOT" == type)
        {
            CHECK_MSG(isNum(o, "marketId"), "marketId is not a JSON number: " + c.text);
            CHECK_MSG(isNum(o, "bookVersion"), "book frame without bookVersion: " + c.text);
            CHECK(isNum(o, "timestamp"));
            CHECK(o.contains("bids") && o.at("bids").is_array() && o.contains("asks") && o.at("asks").is_array());
            for (const char *side : { "bids", "asks" })
            {
                for (const json::value &l : o.at(side).as_array())
                {
                    const json::object &lo = l.as_object();
                    CHECK_MSG(isDec(lo, "price") && isDec(lo, "quantity"), "price is not a decimal string");
                    CHECK(isNum(lo, "orderCount"));
                }
            }
            if (o.contains("stale"))
            {
                CHECK(o.at("stale").is_bool() && o.at("stale").as_bool());
            }
        }
        else if ("BOOK_DELTA" == type)
        {
            CHECK_MSG(isNum(o, "marketId"), "marketId is not a JSON number: " + c.text);
            CHECK_MSG(isNum(o, "bookVersion"), "book frame without bookVersion: " + c.text);
            CHECK(isNum(o, "bidVersion") && isNum(o, "askVersion") && isNum(o, "fromVersion") && isNum(o, "timestamp"));
            // the simulator's change decoder (tools market-sim feed/ws.go wsChange): price, quantity, side, updateType
            bool decodable = o.contains("changes") && o.at("changes").is_array();
            for (const json::value &ch : o.at("changes").as_array())
            {
                const json::object &co = ch.as_object();
                CHECK_MSG(isDec(co, "price") && isDec(co, "quantity"), "price is not a decimal string");
                const bool side = co.contains("side") && co.at("side").is_string() &&
                    ("BID" == co.at("side").as_string() || "ASK" == co.at("side").as_string());
                const bool update = co.contains("updateType") && co.at("updateType").is_string() &&
                    ("NEW_LEVEL" == co.at("updateType").as_string() || "UPDATE_LEVEL" == co.at("updateType").as_string() ||
                        "DELETE_LEVEL" == co.at("updateType").as_string());
                decodable = decodable && side && update && isNum(co, "orderCount");
            }
            CHECK_MSG(decodable, "simulator cannot decode BOOK_DELTA");
        }
        else if ("SUBSCRIPTION_CONFIRMED" == type)
        {
            CHECK(o.contains("status") && o.at("status").is_string() && isNum(o, "marketId"));
        }
        else if ("PONG" == type)
        {
            CHECK(isNum(o, "timestamp"));
        }
        else if ("TRADES_BATCH" == type)
        {
            CHECK(isNum(o, "marketId") && isNum(o, "timestamp") && o.contains("trades") && o.at("trades").is_array());
            for (const json::value &t : o.at("trades").as_array())
            {
                const json::object &to = t.as_object();
                CHECK_MSG(isDec(to, "price") && isDec(to, "quantity"), "price is not a decimal string");
                CHECK(isDec(to, "tradeId") && isNum(to, "timestamp") && isNum(to, "tradeCount") &&
                    1 == to.at("tradeCount").as_int64());
                CHECK(to.contains("side") && ("BUY" == to.at("side").as_string() || "SELL" == to.at("side").as_string()));
            }
        }
        else if ("TICKER_STATS" == type || "TICKERS" == type)
        {
            std::vector<json::object> entries;
            if ("TICKER_STATS" == type)
            {
                entries.push_back(o);
            }
            else
            {
                CHECK(isNum(o, "timestamp") && o.contains("tickers") && o.at("tickers").is_array());
                for (const json::value &e : o.at("tickers").as_array())
                {
                    entries.push_back(e.as_object());
                    CHECK(!e.as_object().contains("type"));
                }
            }
            for (const json::object &e : entries)
            {
                CHECK(isNum(e, "marketId") && isNum(e, "timestamp"));
                for (const char *k : { "lastPrice", "priceChange", "priceChangePercent", "high24h", "low24h", "volume24h" })
                {
                    CHECK_MSG(isDec(e, k), std::string("price is not a decimal string: ") + k);
                }
            }
        }
        else if ("CANDLE_HISTORY" == type || "CANDLE_UPDATE" == type)
        {
            CHECK(isNum(o, "marketId") && o.contains("interval") && o.at("interval").is_string());
            std::vector<json::object> candles;
            if ("CANDLE_UPDATE" == type)
            {
                CHECK("1m" == o.at("interval").as_string() && o.contains("candle"));
                candles.push_back(o.at("candle").as_object());
            }
            else
            {
                for (const json::value &cv : o.at("candles").as_array())
                {
                    candles.push_back(cv.as_object());
                }
            }
            for (const json::object &cd : candles)
            {
                CHECK(isNum(cd, "time") && isNum(cd, "tradeCount"));
                for (const char *k : { "open", "high", "low", "close", "volume" })
                {
                    CHECK_MSG(isDec(cd, k), std::string("price is not a decimal string: ") + k);
                }
            }
        }
        else if ("ERROR" == type)
        {
            CHECK(o.contains("code") && o.at("code").is_string() && o.contains("message") && o.at("message").is_string());
            if (o.contains("parts"))
            {
                CHECK(o.at("parts").is_array());
            }
        }
        else
        {
            CHECK_MSG(false, "unexpected frame type " + type);
        }
    }
    CHECK((types == std::set<std::string>{ "BOOK_SNAPSHOT", "BOOK_DELTA", "SUBSCRIPTION_CONFIRMED", "PONG", "ERROR",
        "TRADES_BATCH", "TICKER_STATS", "TICKERS", "CANDLE_HISTORY", "CANDLE_UPDATE" }));
}
