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
#include <functional>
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

// Frames the matching engine's own publisher sent, with what its own decoder read of each: template, book version and
// sending time (tests/golden/capture-match-frames.sh).
struct MatchFrame
{
    int templateId;
    std::int64_t bookVersion;
    std::int64_t sentAtUs;
    std::vector<std::uint8_t> bytes;
};
#include "match_frames.inc"

using namespace openexchange::gateway;
using namespace openexchange::gateway::marketdata;
namespace fwd = cluster_tools::domain::forwarder;
namespace rt = cluster_tools::runtime;
namespace json = boost::json;

namespace mdlive {

std::int64_t heartbeatEpoch()
{
    namespace codec = cluster_tools::sbe_adapter::forwarder_codec;
    codec::Header h;
    std::int64_t epoch = 0;
    CHECK(codec::readHeader(JAVA_CLUSTER_HEARTBEAT_V13.data(), JAVA_CLUSTER_HEARTBEAT_V13.size(), h) &&
        codec::decodeHeartbeatEpoch(JAVA_CLUSTER_HEARTBEAT_V13.data(), JAVA_CLUSTER_HEARTBEAT_V13.size(), h, epoch) &&
        0 != epoch);
    return epoch;
}

std::vector<std::uint8_t> heartbeatOf(std::int64_t epoch)
{
    std::vector<std::uint8_t> b(JAVA_CLUSTER_HEARTBEAT_V13.begin(), JAVA_CLUSTER_HEARTBEAT_V13.end());
    const std::int64_t was = heartbeatEpoch();
    int found = 0;
    for (std::size_t at = 8; at + sizeof was <= b.size(); ++at)
    {
        std::int64_t here = 0;
        std::memcpy(&here, b.data() + at, sizeof here);
        if (here == was)
        {
            std::memcpy(b.data() + at, &epoch, sizeof epoch);
            found++;
            at += sizeof was - 1;
        }
    }
    CHECK(1 == found);
    return b;
}

}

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

// ---- hand-built ME frames (order schema id 1 v15, the layouts the library's codec static_asserts). The `timestamp`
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
    // the root block ends with bookVersion, clusterTimeUs
    constexpr std::size_t ROOT = fwd::SNAPSHOT_BLOCK_LENGTH;
    std::vector<std::uint8_t> b(8 + ROOT + 4 + 20 * bids.size() + 4 + 20 * asks.size(), 0);
    put<std::uint16_t>(b, 0, static_cast<std::uint16_t>(ROOT));
    put<std::uint16_t>(b, 2, 22);
    put<std::uint16_t>(b, 4, 1);
    put<std::uint16_t>(b, 6, 15);
    // 8 leadershipTermId, 16 meEpoch: stamped by the rig
    put<std::int32_t>(b, 24, market);
    put<std::int64_t>(b, 28, timestamp * 1000 + SUB_MS_US);
    put<std::int64_t>(b, 8 + ROOT - 16, version);
    put<std::int64_t>(b, 8 + ROOT - 8, timestamp * 1000); // clusterTimeUs
    std::size_t at = 8 + ROOT;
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
    // the root block ends with bookVersion, fromVersion, clusterTimeUs
    constexpr std::size_t ROOT = fwd::DELTA_BLOCK_LENGTH;
    std::vector<std::uint8_t> b(8 + ROOT + 4 + 22 * changes.size(), 0);
    put<std::uint16_t>(b, 0, static_cast<std::uint16_t>(ROOT));
    put<std::uint16_t>(b, 2, 25);
    put<std::uint16_t>(b, 4, 1);
    put<std::uint16_t>(b, 6, 15);
    put<std::int32_t>(b, 24, market);
    put<std::int64_t>(b, 28, timestamp * 1000 + SUB_MS_US);
    put<std::int64_t>(b, 8 + ROOT - 24, to);
    put<std::int64_t>(b, 8 + ROOT - 16, from);
    put<std::int64_t>(b, 8 + ROOT - 8, timestamp * 1000); // clusterTimeUs
    std::size_t at = 8 + ROOT;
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

// A frame that is only a message header and `body` bytes of 0x7f: for templates nothing may be read of.
std::vector<std::uint8_t> opaque(std::uint16_t templateId, std::size_t body = 64)
{
    std::vector<std::uint8_t> b(8 + body, 0x7f);
    put<std::uint16_t>(b, 0, static_cast<std::uint16_t>(body));
    put<std::uint16_t>(b, 2, templateId);
    put<std::uint16_t>(b, 4, 1);
    put<std::uint16_t>(b, 6, cluster_tools::sbe_adapter::forwarder_codec::MATCH_VERSION);
    return b;
}

// 30 LastTrade of a market: header and root block (leadershipTermId, meEpoch, marketId first)
std::vector<std::uint8_t> lastTrade(std::int32_t market)
{
    std::vector<std::uint8_t> b = opaque(30, 44);
    put<std::int32_t>(b, 24, market);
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
        served(expected),
        core(BookCoreSettings{ expected, MarketDataReadyBounds{ 10'000, 15'000 } }, served, stats,
            [] { return std::int64_t{ 1'700'000'009'999'123LL }; }), // the wall clock, epoch microseconds
        me(core, stats, now)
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
    void up(std::int64_t term) { me.up(term); }
    void leader(std::int64_t term) { me.leader(term); }
    void down() { me.down(); }
    void egress(const std::vector<std::uint8_t> &frame) { me.egress(frame, me.client.term); }
    void egress(const std::vector<std::uint8_t> &frame, std::int64_t frameTerm) { me.egress(frame, frameTerm); }
    void data(const std::vector<std::uint8_t> &frame) { data(frame, me.client.term); }
    void data(const std::vector<std::uint8_t> &frame, std::int64_t term, std::int64_t epoch = mdlive::heartbeatEpoch())
    {
        me.data(frame, term, epoch);
    }
    void raw(const std::vector<std::uint8_t> &frame) { me.raw(frame); }
    Status status() const
    {
        Status s;
        core.fillStatus(s);
        s.driverConnected = true;
        return s;
    }
    MdStats stats;
    ServedMarkets served; // before core: the core keeps a reference
    BookCore core;
    std::int64_t now = 1'000 * MS;
    mdlive::Me me;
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
    rig.data(JAVA_BOOK_SNAPSHOT_EMPTY);
    rig.data(JAVA_BOOK_SNAPSHOT_20x20);
    rig.data(delta80Base());
    rig.data(JAVA_BOOK_DELTA_80);
    rig.core.ping(1);
    rig.core.badRequest(1, "unknown action 'x'");
    std::vector<Captured> out = client->frames;
    // the trade side: the handshake TICKERS, the initial state, a flush and a TICKERS change
    mdlive::LiveRig live;
    live.egress(JAVA_CLUSTER_HEARTBEAT_V13);
    live.data(JAVA_BOOK_SNAPSHOT_20x20);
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
    // the versions the archive's frame gate reads: an archive holds 2 and 3 after an engine update
    const std::string jMin = std::to_string(cluster_tools::archive::JOURNAL_SCHEMA_VERSION_MIN);
    const std::string j = std::to_string(cluster_tools::archive::JOURNAL_SCHEMA_VERSION);
    const std::string o = std::to_string(cluster_tools::sbe_adapter::forwarder_codec::MATCH_VERSION);
    CHECK_MSG(std::string::npos != json.find("],\"provides\":{\"market-history-db\":" +
        std::to_string(MARKET_HISTORY_SCHEMA_VERSION) + "},\"requires\":{\"me-journal\":[" + jMin + "," + j +
        "],\"order-wire\":[" + o + "," + o + "]}}"), json);
    CHECK(1 == MARKET_HISTORY_SCHEMA_VERSION && 2 == cluster_tools::archive::JOURNAL_SCHEMA_VERSION_MIN &&
        3 == cluster_tools::archive::JOURNAL_SCHEMA_VERSION &&
        15 == cluster_tools::sbe_adapter::forwarder_codec::MATCH_VERSION);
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
    CHECK(s.pendingTrades == 65'536 && s.commitBatch == 512);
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
    CHECK(1103 == client.marketDataStreamId && client.egressStreamId != client.marketDataStreamId);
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
        { { "MD_EXPECTED_MARKETS", "1,501" }, "invalid setting: MD_EXPECTED_MARKETS" },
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
    rig.data(JAVA_BOOK_SNAPSHOT_EMPTY); // in the order of their versions: a lower one would be an old frame
    rig.data(JAVA_BOOK_SNAPSHOT_20x20);
    rig.data(delta80Base());
    rig.data(JAVA_BOOK_DELTA_80);
    CHECK(7 == client->frames.size());
    if (7 == client->frames.size())
    {
        golden("book_snapshot_empty", client->frames[3].text);
        golden("book_snapshot_20x20", client->frames[4].text);
        golden("book_snapshot_base", client->frames[5].text);
        golden("book_delta_80", client->frames[6].text);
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
    rig.data(snapshot(3, v, 1'700'000'000'000LL, { { 100'000'000, 1, 1 } }, { { 200'000'000, 1, 1 } }));
    for (int round = 0; round < 2; ++round)
    {
        const std::size_t before = client->frames.size();
        // a delta on the chain: sent
        rig.data(delta(3, v, v + 1, 1'700'000'000'001LL, { { 100'000'000, 2, 2, 0, 1 } }));
        // a delta with a wrong fromVersion: the chain breaks, the book goes stale
        rig.data(delta(3, v + 5, v + 6, 1'700'000'000'002LL, { { 100'000'000, 3, 3, 0, 1 } }));
        CHECK(MdBookState::BROKEN == rig.core.bookState(3, rig.now));
        // more deltas while broken: never sent
        rig.data(delta(3, v + 6, v + 7, 1'700'000'000'003LL, { { 100'000'000, 4, 4, 0, 1 } }));
        rig.data(delta(3, v + 7, v + 8, 1'700'000'000'004LL, { { 100'000'000, 5, 5, 0, 1 } }));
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
        rig.data(snapshot(3, v, 1'700'000'000'010LL, { { 100'000'000, 9, 1 } }, { { 200'000'000, 1, 1 } }));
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
    rig.data(JAVA_BOOK_SNAPSHOT_20x20);
    CHECK(MdBookState::FRESH == rig.core.bookState(3, rig.now));
    const std::size_t before = client->frames.size();
    rig.down();
    const auto got = since(client, before);
    CHECK(1 == got.size() && std::string::npos != got[0].text.find("\"bids\":[],\"asks\":[]") &&
        std::string::npos != got[0].text.find("\"stale\":true"));
    CHECK(MdBookState::NO_SNAPSHOT == rig.core.bookState(3, rig.now));
    // a book frame of an ended term never reaches the ladder
    rig.up(5);
    rig.egress(JAVA_CLUSTER_HEARTBEAT_V13);
    rig.data(JAVA_BOOK_SNAPSHOT_20x20, 4);
    CHECK(1 == rig.stats.staleTerm.load() && MdBookState::NO_SNAPSHOT == rig.core.bookState(3, rig.now));
}

TEST(md_catalog_market_ids)
{
    auto env = mdEnv();
    env["MD_EXPECTED_MARKETS"] = "1,6,500";
    const auto p = md(env);
    CHECK_MSG(p.ok(), joined(p.errors));
    CHECK((p.settings.expectedMarkets == std::vector<int>{ 1, 6, 500 }));
    Rig rig(p.settings.expectedMarkets);
    const MarketDataReadyBounds bounds{ 10'000, 15'000 };
    auto client = rig.client(1, 500);
    rig.up(1);
    rig.egress(JAVA_CLUSTER_HEARTBEAT_V13);
    for (const int id : { 1, 6, 0, 501 })
    {
        rig.data(snapshot(id, 10, 1, {}, {}));
    }
    CHECK(2 == rig.stats.foreignMarket.load());
    CHECK(!failing(marketDataBookConditions(rig.status(), rig.now, bounds)).empty());
    CHECK(MdBookState::FRESH == rig.core.bookState(6, rig.now));
    CHECK(MdBookState::NO_SNAPSHOT == rig.core.bookState(500, rig.now));
    rig.data(snapshot(500, 20, 2, { { 100'000'000, 1, 1 } }, {}));
    CHECK(failing(marketDataBookConditions(rig.status(), rig.now, bounds)).empty());
    rig.data(delta(500, 20, 21, 3, { { 100'000'000, 2, 2, 0, 1 } }));
    CHECK(!client->frames.empty() && FrameType::BOOK_DELTA == client->frames.back().type &&
        500 == parsed(client->frames.back().text).at("marketId").as_int64());
    rig.down();
    CHECK(MdBookState::NO_SNAPSHOT == rig.core.bookState(500, rig.now));
    CHECK(!rig.status().mdMarkets[499].ladderOk);
    CHECK(!client->frames.empty() && client->frames.back().text.find("\"stale\":true") != std::string::npos);
}

// MD_EXPECTED_MARKETS is a minimum: a market the ME added while the process runs is served from its first frame on.
TEST(md_market_joins_on_arrival)
{
    Rig rig; // expected 1,2,3
    const MarketDataReadyBounds bounds{ 10'000, 15'000 };
    rig.up(1);
    rig.egress(JAVA_CLUSTER_HEARTBEAT_V13);
    for (const int id : { 1, 2, 3 })
    {
        rig.data(snapshot(id, 10, 1, {}, {}));
    }
    auto open = rig.client(1, 3); // connected before the market exists
    auto early = rig.client(2, 4);
    auto ready = [&] { return failing(marketDataBookConditions(rig.status(), rig.now, bounds)).empty(); };
    CHECK(ready());
    CHECK_MSG(MdBookState::NOT_SERVED == rig.core.bookState(4, rig.now), "market served before anything of it arrived");

    // something of it arrived, no snapshot yet (a trade, then a delta without a chain): served, readiness untouched
    rig.served.add(4);
    rig.data(delta(4, 20, 21, 3, { { 100'000'000, 2, 2, 0, 1 } }));
    rig.core.doWork(rig.now);
    CHECK(MdBookState::NO_SNAPSHOT == rig.core.bookState(4, rig.now));
    CHECK_MSG(ready() && 0 == rig.stats.booksStale.load(), "an added market without a book took the service out");

    // its first snapshot reaches the subscription made before it existed, and readiness is judged on it from here on
    const std::size_t before = early->frames.size();
    const std::size_t others = open->frames.size();
    rig.data(snapshot(4, 50, 1'700'000'000'000LL, { { 100'000'000, 1, 1 } }, {}));
    const auto got = since(early, before);
    CHECK(1 == got.size() && FrameType::BOOK_SNAPSHOT == got[0].type &&
        4 == parsed(got[0].text).at("marketId").as_int64() && std::string::npos == got[0].text.find("stale"));
    CHECK(others == open->frames.size());
    CHECK(ready() && MdBookState::FRESH == rig.core.bookState(4, rig.now));
    rig.now += 16'000 * MS;
    rig.egress(JAVA_CLUSTER_HEARTBEAT_V13);
    for (const int id : { 1, 2, 3 }) // 4 alone is silent
    {
        rig.data(snapshot(id, 10, 1, {}, {}));
    }
    rig.core.doWork(rig.now);
    CHECK(!ready() && 1 == rig.stats.booksStale.load());
    rig.data(snapshot(4, 60, 1'700'000'000'000LL, {}, {}));
    CHECK(ready());

    // /health names it next to the expected ones, with its own freshness
    AdminView v;
    v.role = Role::MARKETDATA;
    v.status = rig.status();
    v.nowNs = rig.now;
    v.watchdogMs = 5000;
    v.marketDataBounds = bounds;
    int http = 0;
    const json::object books = parsed(renderHealth(v, http)).at("books").as_object();
    CHECK(4 == books.size());
    const json::object &four = books.at("4").as_object();
    CHECK("fresh" == four.at("state").as_string() && !four.at("expected").as_bool() && four.at("required").as_bool());
    CHECK(books.at("1").as_object().at("expected").as_bool());

    // a new ME session: like every other book it waits for its snapshot again
    rig.down();
    CHECK(MdBookState::NO_SNAPSHOT == rig.core.bookState(4, rig.now) && !ready());
}

// A subscription that names a market id nothing arrived for: the answer of an expected market without a snapshot, an
// empty book marked stale, and the first frame follows on it. Asking adds no market.
TEST(md_subscribe_before_the_first_frame)
{
    for (const char *const run : { "first start", "after a restart" }) // a restarted process knows nothing of the first
    {
        Rig rig; // expected 1,2,3
        const MarketDataReadyBounds bounds{ 10'000, 15'000 };
        rig.up(1);
        rig.egress(JAVA_CLUSTER_HEARTBEAT_V13);
        auto expected = rig.client(1, 3);
        auto early = rig.client(2, 7);
        CHECK(expected->frames.size() == early->frames.size() && early->frames.size() >= 2);
        for (std::size_t i = 0; i < early->frames.size() && i < expected->frames.size(); ++i)
        {
            json::object want = parsed(expected->frames[i].text);
            const json::object got = parsed(early->frames[i].text);
            if (want.contains("marketId"))
            {
                want["marketId"] = 7;
            }
            CHECK_MSG(want == got, std::string(run) + ": not what an expected market gets: " + early->frames[i].text);
        }
        const std::string book = 2 <= early->frames.size() ? early->frames[1].text : std::string();
        CHECK(std::string::npos != book.find("\"bids\":[],\"asks\":[]") &&
            std::string::npos != book.find("\"stale\":true"));

        // 500 ids asked for on one connection, and the refused ones: nothing is served, listed or judged because of it
        for (const int id : { 1, 2, 3 })
        {
            rig.data(snapshot(id, 10, 1, {}, {}));
        }
        auto greedy = rig.client(3, 1);
        for (int id = 1; id <= 500; ++id)
        {
            rig.core.subscribe(3, id, rig.now);
        }
        CHECK(std::string::npos == greedy->frames.back().text.find("UNKNOWN_MARKET"));
        for (const std::int64_t id : { std::int64_t{ 0 }, std::int64_t{ -1 }, std::int64_t{ 501 }, INT64_MAX })
        {
            rig.core.subscribe(3, id, rig.now);
            CHECK(std::string::npos != greedy->frames.back().text.find("UNKNOWN_MARKET"));
        }
        rig.core.doWork(rig.now);
        CHECK((rig.served.ids() == std::vector<int>{ 1, 2, 3 }));
        CHECK(MdBookState::NOT_SERVED == rig.core.bookState(7, rig.now) && 0 == rig.stats.booksStale.load());
        CHECK(failing(marketDataBookConditions(rig.status(), rig.now, bounds)).empty());
        AdminView v;
        v.role = Role::MARKETDATA;
        v.status = rig.status();
        v.nowNs = rig.now;
        v.watchdogMs = 5000;
        v.marketDataBounds = bounds;
        int http = 0;
        CHECK(3 == parsed(renderHealth(v, http)).at("books").as_object().size());

        // the first frame, on the subscription made before it
        const std::size_t before = early->frames.size();
        rig.data(snapshot(7, 50, 1'700'000'000'000LL, { { 100'000'000, 1, 1 } }, {}));
        rig.data(delta(7, 50, 51, 3, { { 100'000'000, 2, 2, 0, 1 } }));
        const auto got = since(early, before);
        CHECK_MSG(2 == got.size() && FrameType::BOOK_SNAPSHOT == got[0].type && FrameType::BOOK_DELTA == got[1].type,
            std::string(run) + ": the first frames did not reach the subscription");
        CHECK(!got.empty() && 7 == parsed(got[0].text).at("marketId").as_int64() &&
            std::string::npos == got[0].text.find("stale"));
        CHECK((rig.served.ids() == std::vector<int>{ 1, 2, 3, 7 }));
    }
}

TEST(md_market_id_outside_the_range)
{
    Rig rig;
    auto a = rig.client(1, 3);
    rig.egress(JAVA_CLUSTER_HEARTBEAT_V13);
    const std::size_t before = a->frames.size();
    for (const int id : { 0, -1, 501, 1'000'000 })
    {
        rig.data(snapshot(id, 50, 1'700'000'000'000LL, { { 100'000'000, 1, 1 } }, {}));
        CHECK(!rig.served.add(id) && !rig.core.served(id));
    }
    CHECK(4 == rig.stats.foreignMarket.load() && 0 == rig.stats.snapshots.load() && 0 == rig.stats.breaks.load());
    CHECK(before == a->frames.size());
    CHECK((rig.served.ids() == std::vector<int>{ 1, 2, 3 }));
}

TEST(md_egress_templates_dropped_unread)
{
    Rig rig;
    auto client = rig.client(1, 3);
    rig.egress(JAVA_CLUSTER_HEARTBEAT_V13);
    const std::size_t before = client->frames.size();
    const auto others = [&] {
        return rig.stats.snapshots.load() + rig.stats.deltas.load() + rig.stats.foreignMarket.load() +
            rig.stats.malformedNoMarket.load() + rig.stats.schemaRefused.load() + rig.stats.staleTerm.load() +
            rig.stats.breaks.load() + rig.stats.otherEpoch.load();
    };
    // the session: a template this service has no use for moves one counter and nothing else
    rig.egress(opaque(29));
    rig.egress(opaque(24));
    CHECK(2 == rig.stats.dropped.load() && 0 == others());
    // books come from the market data stream only: one on the session is dropped like any other
    rig.egress(snapshot(3, 10, 1, { { 100'000'000, 1, 1 } }, {}));
    CHECK_MSG(3 == rig.stats.dropped.load() && 0 == others() && client->frames.size() == before,
        "a book frame of the session egress was used");
    // the stream: LastTrade is counted and not used, an unknown template is dropped unread
    rig.data(lastTrade(3));
    rig.data(opaque(26));
    CHECK(1 == rig.stats.lastTrades.load() && 1 == rig.stats.streamDropped.load() && 0 == others());
    CHECK(client->frames.size() == before && 1 == rig.stats.heartbeats.load());
    // a book frame of another order-schema version is refused undecoded
    auto v11 = JAVA_BOOK_SNAPSHOT_20x20;
    put<std::uint16_t>(v11, 6, 11);
    rig.data(v11);
    CHECK(1 == rig.stats.schemaRefused.load() && 0 == rig.stats.snapshots.load());
}

// ---------------------------------------------------------------- the market data stream: term, epoch, silence

namespace {

const std::vector<L> BID_A = { { 100'000'000, 1, 1 } };
const std::vector<L> BID_B = { { 150'000'000, 7, 2 } };

std::size_t snapshotsWith(const std::vector<Captured> &frames, const std::string &text)
{
    return static_cast<std::size_t>(std::count_if(frames.begin(), frames.end(), [&](const Captured &c) {
        return FrameType::BOOK_SNAPSHOT == c.type && std::string::npos != c.text.find(text);
    }));
}

}

// A deposed leader that still sends is dropped, whether the stream or the session showed the new term first.
TEST(md_stream_old_term_dropped)
{
    for (const bool streamFirst : { true, false })
    {
        Rig rig;
        auto client = rig.client(1, 1);
        rig.up(4);
        rig.egress(JAVA_CLUSTER_HEARTBEAT_V13);
        rig.data(snapshot(1, 100, 1, BID_A, {}), 4);
        if (streamFirst)
        {
            rig.data(snapshot(1, 200, 1, BID_B, {}), 5);
        }
        else
        {
            rig.leader(5);
        }
        const std::size_t before = client->frames.size();
        const std::uint64_t taken = rig.stats.snapshots.load();
        rig.data(snapshot(1, 300, 1, BID_A, {}), 4);
        rig.data(delta(1, 200, 201, 1, { { 150'000'000, 8, 2, 0, 1 } }), 4);
        CHECK_MSG(before == client->frames.size() && taken == rig.stats.snapshots.load() &&
            2 == rig.stats.staleTerm.load() && 0 == rig.stats.deltas.load(), "a deposed leader's frame reached a book");
        // the current leader's still pass
        rig.data(snapshot(1, 210, 1, BID_B, {}), 5);
        CHECK(MdBookState::FRESH == rig.core.bookState(1, rig.now) && before + 1 == client->frames.size());
    }
}

// A higher term empties every ladder before its first frame is applied: a market the new leader has not sent yet holds
// nothing of the old one, and a delta of the new leader that would continue the old leader's book is not applied.
TEST(md_stream_higher_term_resets_every_ladder)
{
    Rig rig;
    auto one = rig.client(1, 1);
    auto two = rig.client(2, 2);
    rig.up(4);
    rig.egress(JAVA_CLUSTER_HEARTBEAT_V13);
    rig.data(snapshot(1, 100, 1, BID_A, {}), 4);
    rig.data(snapshot(2, 100, 1, BID_A, {}), 4);
    const std::size_t ones = one->frames.size();
    const std::size_t twos = two->frames.size();
    rig.data(delta(1, 100, 101, 1, { { 100'000'000, 9, 9, 0, 1 } }), 5); // fits the old leader's chain exactly
    CHECK_MSG(MdBookState::NO_SNAPSHOT == rig.core.bookState(1, rig.now) &&
        MdBookState::NO_SNAPSHOT == rig.core.bookState(2, rig.now), "books of two leaders met in one ladder");
    const auto got = since(one, ones);
    CHECK(1 == got.size() && 1 == snapshotsWith(got, "\"bids\":[],\"asks\":[]") && 1 == snapshotsWith(got, "\"stale\":true"));
    CHECK(1 == since(two, twos).size() && 1 == snapshotsWith(since(two, twos), "\"stale\":true"));
    CHECK(1 == rig.stats.termResets.load());
    rig.data(snapshot(1, 200, 1, BID_B, {}), 5);
    CHECK(MdBookState::FRESH == rig.core.bookState(1, rig.now) &&
        MdBookState::NO_SNAPSHOT == rig.core.bookState(2, rig.now));
}

// Whatever starts a new sender, every ladder is empty before its first frame, so book versions that start again far
// below the old ones are taken: by a new leader, a new session or a new genesis.
TEST(md_stream_lower_versions_after_every_reset)
{
    const std::int64_t epoch = mdlive::heartbeatEpoch();
    struct Change
    {
        const char *what;
        std::int64_t term;
        std::int64_t epoch;
        std::function<void(Rig &)> begin;
    };
    const std::vector<Change> changes = {
        { "a new leader, seen on the stream", 5, epoch, [](Rig &) {} },
        { "a new leader, seen on the session", 5, epoch, [](Rig &r) { r.leader(5); } },
        { "a new session in the same term", 4, epoch, [](Rig &r) {
             r.down();
             r.up(4);
             r.egress(JAVA_CLUSTER_HEARTBEAT_V13);
         } },
        { "a new session in a higher term", 5, epoch, [](Rig &r) {
             r.down();
             r.up(5);
             r.egress(JAVA_CLUSTER_HEARTBEAT_V13);
         } },
        { "a new genesis, its terms from 0", 0, epoch + 1, [=](Rig &r) {
             r.down();
             r.up(0);
             r.egress(mdlive::heartbeatOf(epoch + 1));
         } },
        { "another epoch on the open session", 4, epoch + 1, [=](Rig &r) { r.egress(mdlive::heartbeatOf(epoch + 1)); } },
    };
    for (const Change &c : changes)
    {
        const std::string what = c.what;
        Rig rig;
        auto client = rig.client(1, 1);
        rig.up(4);
        rig.egress(JAVA_CLUSTER_HEARTBEAT_V13);
        rig.data(snapshot(1, 5'000, 1, BID_A, {}), 4);
        rig.data(snapshot(2, 6'000, 1, BID_A, {}), 4);
        c.begin(rig);
        rig.data(snapshot(2, 7, 1, BID_B, {}), c.term, c.epoch); // market 1 is still to come
        CHECK_MSG(MdBookState::NO_SNAPSHOT == rig.core.bookState(1, rig.now) &&
            MdBookState::FRESH == rig.core.bookState(2, rig.now), what + ": a book outlived its sender");
        const std::size_t before = client->frames.size();
        rig.data(snapshot(1, 3, 1, BID_B, {}), c.term, c.epoch);
        rig.data(delta(1, 3, 4, 1, { { 150'000'000, 8, 2, 0, 1 } }), c.term, c.epoch);
        CHECK_MSG(MdBookState::FRESH == rig.core.bookState(1, rig.now) && before + 2 == client->frames.size() &&
            1 == rig.stats.deltas.load() && 0 == rig.stats.breaks.load(), what + ": the lower versions were not taken");
    }
}

// Two leaders sending at once, frame by frame: the client sees one unbroken chain of the new leader.
TEST(md_stream_two_leaders_never_mix)
{
    Rig rig;
    auto client = rig.client(1, 1);
    rig.up(4);
    rig.egress(JAVA_CLUSTER_HEARTBEAT_V13);
    rig.data(snapshot(1, 100, 1, BID_A, {}), 4);
    rig.data(snapshot(1, 100, 1, BID_B, {}), 5); // the same version, another book
    for (std::int64_t v = 100; v < 120; ++v)
    {
        // every delta of the old leader fits the version the ladder is at
        rig.data(delta(1, v, v + 1, 1, { { 100'000'000, 1000 + v, 1, 0, 0 } }), 4);
        rig.data(delta(1, v, v + 1, 1, { { 150'000'000, 2000 + v, 1, 0, 1 } }), 5);
    }
    ChainModel chain;
    for (const Captured &c : client->frames)
    {
        chain.see(c);
    }
    CHECK_MSG(!chain.brokenServed && chain.live && 120 == chain.version && 0 == rig.stats.breaks.load() &&
        20 == rig.stats.deltas.load() && 20 == rig.stats.staleTerm.load(), "frames of two leaders in one ladder");
}

// The session learns of a leader the stream has already shown: the new leader's books stay, only the session has to
// prove itself again.
TEST(md_stream_ahead_of_the_session)
{
    Rig rig;
    const MarketDataReadyBounds bounds{ 10'000, 15'000 };
    auto client = rig.client(1, 1);
    rig.up(4);
    rig.egress(JAVA_CLUSTER_HEARTBEAT_V13);
    rig.data(snapshot(1, 200, 1, BID_B, {}), 5);
    const std::size_t before = client->frames.size();
    rig.leader(5);
    CHECK_MSG(MdBookState::FRESH == rig.core.bookState(1, rig.now) && before == client->frames.size(),
        "the new leader's book was thrown away");
    CHECK(!failing(marketDataSessionConditions(rig.status(), rig.now, bounds)).empty());
    rig.egress(JAVA_CLUSTER_HEARTBEAT_V13);
    CHECK(failing(marketDataSessionConditions(rig.status(), rig.now, bounds)).empty());
}

// No book before a heartbeat of the CURRENT session has named the epoch, in a process that knows the epoch from an
// earlier session and in a fresh one. The frames wait and count once it has.
TEST(md_stream_waits_for_the_heartbeat)
{
    for (const bool running : { true, false })
    {
        Rig rig;
        auto client = rig.client(1, 1);
        rig.up(4);
        if (running)
        {
            rig.egress(JAVA_CLUSTER_HEARTBEAT_V13);
            rig.data(snapshot(1, 90, 1, BID_A, {}));
            rig.down();
            rig.up(4);
        }
        const std::size_t before = client->frames.size();
        rig.data(snapshot(1, 100, 1, BID_B, {}));
        rig.egress(opaque(29)); // a frame of the session, but no heartbeat
        CHECK_MSG(MdBookState::NO_SNAPSHOT == rig.core.bookState(1, rig.now) && before == client->frames.size(),
            "a book before the session's heartbeat");
        rig.egress(mdlive::heartbeatOf(0)); // an ME without a genesis names none
        CHECK(MdBookState::NO_SNAPSHOT == rig.core.bookState(1, rig.now));
        rig.egress(JAVA_CLUSTER_HEARTBEAT_V13);
        const auto got = since(client, before);
        CHECK(MdBookState::FRESH == rig.core.bookState(1, rig.now) && 1 == got.size() &&
            0 == snapshotsWith(got, "\"stale\":true"));
    }
}

// A leader cut off from its cluster can still open a session: its term is below the one already seen, its books are
// not served, and the session is given up. Only another epoch starts the terms again.
TEST(md_stream_term_survives_a_new_session)
{
    Rig rig;
    const std::int64_t epoch = mdlive::heartbeatEpoch();
    rig.up(5);
    rig.egress(JAVA_CLUSTER_HEARTBEAT_V13);
    rig.data(snapshot(1, 100, 1, BID_A, {}));
    rig.down();
    rig.up(4);
    rig.egress(JAVA_CLUSTER_HEARTBEAT_V13);
    rig.data(snapshot(1, 300, 1, BID_B, {}));
    CHECK_MSG(MdBookState::NO_SNAPSHOT == rig.core.bookState(1, rig.now), "a cut-off leader's book was served");
    CHECK(!rig.me.lost());
    rig.now += 2'000 * MS;
    CHECK(rig.me.lost() && 1 == rig.stats.streamReconnects.load());
    // a new genesis: its terms start again
    rig.down();
    rig.up(0);
    rig.egress(mdlive::heartbeatOf(epoch + 1));
    CHECK(!rig.core.bookSeen());
    rig.data(snapshot(1, 10, 1, BID_B, {}), 0, epoch + 1);
    CHECK(MdBookState::FRESH == rig.core.bookState(1, rig.now) && rig.core.bookSeen());
}

TEST(md_stream_other_epoch_dropped)
{
    Rig rig;
    const std::int64_t epoch = mdlive::heartbeatEpoch();
    auto client = rig.client(1, 1);
    rig.egress(JAVA_CLUSTER_HEARTBEAT_V13);
    rig.data(snapshot(1, 60, 1, BID_B, {}));
    const std::size_t before = client->frames.size();
    const Status then = rig.status();
    rig.now += 100 * MS;
    // never reaches a ladder, not with a higher term either, and it does not raise the term
    rig.data(snapshot(1, 70, 1, BID_A, {}), 9, epoch + 7);
    rig.data(delta(1, 60, 61, 1, { { 150'000'000, 8, 2, 0, 1 } }), 1, epoch + 7);
    rig.data(snapshot(1, 80, 1, BID_A, {}), 1, 0);
    CHECK_MSG(before == client->frames.size() && 3 == rig.stats.otherEpoch.load(), "a frame of another epoch was used");
    CHECK(then.mdLastStreamNs == rig.status().mdLastStreamNs); // and it is no sign of life
    rig.data(delta(1, 60, 61, 1, { { 150'000'000, 8, 2, 0, 1 } }));
    CHECK(MdBookState::FRESH == rig.core.bookState(1, rig.now) && 1 == rig.stats.deltas.load());
}

// The session is alive and the stream is silent: every book turns stale, the empty one too, /ready says so, and the
// stream is subscribed again every 15 s for as long as it lasts. The session is never given up for it.
TEST(md_stream_silent_is_not_ready)
{
    Rig rig;
    const MarketDataReadyBounds bounds{ 10'000, 15'000 };
    rig.up(1);
    rig.egress(JAVA_CLUSTER_HEARTBEAT_V13);
    rig.data(snapshot(1, 100, 1, BID_A, {}));
    rig.data(snapshot(2, 100, 1, {}, {}));
    rig.data(snapshot(3, 100, 1, {}, {}));
    CHECK(failing(marketDataBookConditions(rig.status(), rig.now, bounds)).empty());
    bool lost = false;
    const auto silentSeconds = [&] { // until the next subscription; the heartbeats go on
        for (int i = 1; i <= 400; ++i)
        {
            rig.now += 1000 * MS;
            rig.egress(JAVA_CLUSTER_HEARTBEAT_V13);
            rig.core.doWork(rig.now);
            lost = lost || rig.me.lost();
            if (rig.me.renewed(false))
            {
                return i;
            }
        }
        return 0;
    };
    for (int round = 1; round <= 4; ++round)
    {
        const int seconds = silentSeconds();
        CHECK_MSG(15 == seconds, "subscribed again after " + std::to_string(seconds) + " s");
        rig.egress(JAVA_CLUSTER_HEARTBEAT_V13);
        rig.core.doWork(rig.now);
        const Status s = rig.status();
        CHECK(failing(marketDataSessionConditions(s, rig.now, bounds)).empty());
        CHECK_MSG((failing(marketDataBookConditions(s, rig.now, bounds)) == std::vector<std::string>{ "book_fresh" }) &&
            3 == rig.stats.booksStale.load(), "ready on a silent market data stream");
        CHECK(static_cast<std::uint64_t>(round) == rig.stats.streamRenewals.load());
    }
    CHECK_MSG(!lost && 0 == rig.stats.streamReconnects.load(), "a silent stream costs the session");
    // what the old subscription lost is not guessed: a delta that fits the book from before it is not used
    rig.data(delta(1, 100, 101, 1, { { 150'000'000, 8, 2, 0, 1 } }));
    CHECK(MdBookState::NO_SNAPSHOT == rig.core.bookState(1, rig.now));
    // the next full books end it
    for (const int id : { 1, 2, 3 })
    {
        rig.data(snapshot(id, 200, 1, BID_A, {}));
    }
    CHECK(failing(marketDataBookConditions(rig.status(), rig.now, bounds)).empty() && 15 == silentSeconds());
}

// A session whose market data subscription does not stand is up and stays up, not ready; the client tries again, and
// the first full books after it stands make the service ready.
TEST(md_stream_session_without_a_subscription)
{
    Rig rig;
    const MarketDataReadyBounds bounds{ 10'000, 15'000 };
    rig.me.client.subscribed = false;
    rig.up(1);
    for (int i = 0; i < 120; ++i)
    {
        rig.now += 1000 * MS;
        rig.egress(JAVA_CLUSTER_HEARTBEAT_V13);
        rig.core.doWork(rig.now);
        CHECK(!rig.me.lost() && !rig.me.renewed(true)); // the client is at it already
    }
    CHECK(failing(marketDataSessionConditions(rig.status(), rig.now, bounds)).empty());
    CHECK((failing(marketDataBookConditions(rig.status(), rig.now, bounds)) == std::vector<std::string>{ "book_fresh" }));
    rig.me.client.subscribed = true;
    for (const int id : { 1, 2, 3 })
    {
        rig.data(snapshot(id, 200, 1, BID_A, {}));
    }
    CHECK(failing(marketDataBookConditions(rig.status(), rig.now, bounds)).empty());
}

// An exchange without a market sends nothing, and that is no fault, however long; a trade of its genesis, known from
// the history, says there must be a market.
TEST(md_stream_empty_exchange_is_no_fault)
{
    Rig rig{ std::vector<int>{} }; // no market expected either
    rig.up(1);
    bool renewed = false;
    const auto hour = [&] {
        for (int i = 0; i < 3600; ++i)
        {
            rig.now += 1000 * MS;
            rig.egress(JAVA_CLUSTER_HEARTBEAT_V13);
            renewed = renewed || rig.me.lost() || rig.me.renewed(false);
        }
    };
    hour();
    rig.data(snapshot(1, 1, 1, {}, {}), 0);                                // an ended term
    rig.data(snapshot(1, 1, 1, {}, {}), 1, mdlive::heartbeatEpoch() + 1);  // another epoch
    rig.data(snapshot(501, 1, 1, {}, {}));                                  // no market
    hour();
    CHECK_MSG(!renewed && 0 == rig.stats.streamRenewals.load(), "an empty exchange is taken for a silent stream");
    CHECK(MdBookState::NOT_SERVED == rig.core.bookState(1, rig.now));
    rig.now += 1000 * MS;
    CHECK(rig.me.renewed(true));
    // from the first book on, silence is a fault
    rig.data(snapshot(1, 1, 1, {}, {}));
    CHECK(!rig.me.renewed(false));
    rig.now += 16'000 * MS;
    CHECK(rig.me.renewed(false) && !rig.me.lost());
}

// A stream that is mute from the start although a market is expected: it is subscribed again, with a pause that grows
// from 15 s to 2 min, on the same session. From the first book on the rule of a silent stream holds.
TEST(md_stream_mute_from_the_start)
{
    Rig rig;
    rig.up(1);
    std::string at;
    int renewals = 0;
    bool lost = false;
    for (int i = 1; i <= 3600; ++i)
    {
        rig.now += 1000 * MS;
        rig.egress(JAVA_CLUSTER_HEARTBEAT_V13);
        lost = lost || rig.me.lost();
        if (rig.me.renewed(false) && ++renewals <= 6)
        {
            at += " " + std::to_string(i);
        }
    }
    CHECK_MSG(" 15 45 105 225 345 465" == at && 32 == renewals, "a mute stream is subscribed again at" + at + ", " +
        std::to_string(renewals) + " times in an hour");
    CHECK(!lost && !failing(marketDataBookConditions(rig.status(), rig.now, { 10'000, 15'000 })).empty());
    rig.data(snapshot(1, 1, 1, {}, {}));
    for (int round = 0; round < 3; ++round)
    {
        rig.now += 14'000 * MS;
        CHECK(!rig.me.renewed(false));
        rig.now += 1000 * MS;
        CHECK(rig.me.renewed(false));
    }
    // another genesis that is mute too starts with the short pause again
    rig.down();
    rig.up(1);
    rig.egress(mdlive::heartbeatOf(mdlive::heartbeatEpoch() + 1));
    rig.now += 15'000 * MS;
    CHECK(rig.me.renewed(false));
    rig.now += 29'000 * MS;
    CHECK(!rig.me.renewed(false));
    rig.now += 1000 * MS;
    CHECK(rig.me.renewed(false));
}

// A frame nobody can read may have been any market's last change. Each kind of it shows in readiness until every market
// has had a full book after it, a quiet market's too; the books are served on.
TEST(md_unreadable_frame_shows_in_readiness)
{
    const MarketDataReadyBounds bounds{ 10'000, 15'000 };
    const std::uint16_t next = cluster_tools::sbe_adapter::forwarder_codec::MATCH_VERSION + 1;
    std::vector<std::uint8_t> change = delta(1, 100, 101, 1, { { 100'000'000, 0, 0, 0, 2 } }); // the bid goes
    put<std::int64_t>(change, 8, 1); // the rig's term and epoch
    put<std::int64_t>(change, 16, mdlive::heartbeatEpoch());
    const auto with = [&](std::size_t at, std::uint16_t value) {
        std::vector<std::uint8_t> f = change;
        put<std::uint16_t>(f, at, value);
        return f;
    };
    const auto cut = [&](std::size_t length) {
        std::vector<std::uint8_t> f = change;
        f.resize(length);
        return f;
    };
    std::vector<std::uint8_t> broken = cut(change.size() - 3);
    put<std::int32_t>(broken, 24, 0x7f7f);
    const std::vector<std::pair<const char *, std::vector<std::uint8_t>>> kinds = {
        { "a short header", cut(5) },
        { "a short body", cut(20) },
        { "a book frame that ends before its market", cut(26) },
        { "a broken frame of an impossible market", broken },
        { "another schema", with(4, 99) },
        { "an unknown template", with(2, 99) },
        { "another version", with(6, next) },
    };
    for (const auto &[kind, frame] : kinds)
    {
        Rig rig;
        auto client = rig.client(1, 1);
        rig.up(1);
        rig.egress(JAVA_CLUSTER_HEARTBEAT_V13);
        for (const int id : { 1, 2, 3 })
        {
            rig.data(snapshot(id, 100, 1, BID_A, {}));
        }
        const auto red = [&] {
            const auto f = failing(marketDataBookConditions(rig.status(), rig.now, bounds));
            return std::find(f.begin(), f.end(), std::string("book_fresh")) != f.end() &&
                !failing(marketDataReadyConditions(rig.status(), rig.now, bounds)).empty();
        };
        const auto green = [&] { return failing(marketDataBookConditions(rig.status(), rig.now, bounds)).empty(); };
        CHECK(green());
        const std::size_t before = client->frames.size();
        rig.raw(frame);
        CHECK_MSG(red(), std::string("ready after ") + kind);
        for (const Condition &c : marketDataBookConditions(rig.status(), rig.now, bounds))
        {
            CHECK(std::string("book_fresh") != c.name || std::string::npos != c.detail.find("market 1 "));
        }
        CHECK(before == client->frames.size());
        for (const int id : { 1, 2, 3 })
        {
            CHECK_MSG(MdBookState::FRESH == rig.core.bookState(id, rig.now), std::string("a book went with ") + kind);
        }
        rig.egress(JAVA_CLUSTER_HEARTBEAT_V13);
        rig.data(lastTrade(1));
        rig.data(delta(2, 100, 101, 1, { { 150'000'000, 8, 2, 0, 1 } })); // a readable change proves nothing
        CHECK(red());
        rig.data(snapshot(1, 101, 1, {}, {}));
        rig.data(snapshot(2, 101, 1, BID_A, {}));
        CHECK_MSG(red(), std::string("ready before every market had a full book after ") + kind);
        rig.data(snapshot(3, 100, 1, BID_A, {})); // the same book again is a full book
        CHECK_MSG(green(), std::string("not ready after every full book, ") + kind);
    }
}

// An unreadable frame that still names its market costs that market's book alone, until its next full book.
TEST(md_unreadable_frame_of_a_known_market)
{
    const MarketDataReadyBounds bounds{ 10'000, 15'000 };
    Rig rig;
    auto one = rig.client(1, 1);
    auto two = rig.client(2, 2);
    rig.up(1);
    rig.egress(JAVA_CLUSTER_HEARTBEAT_V13);
    for (const int id : { 1, 2, 3 })
    {
        rig.data(snapshot(id, 100, 1, BID_A, {}));
    }
    const std::size_t before = two->frames.size();
    std::vector<std::uint8_t> frame = delta(1, 100, 101, 1, { { 100'000'000, 0, 0, 0, 2 } });
    frame.resize(frame.size() - 3);
    rig.data(frame);
    CHECK(MdBookState::BROKEN == rig.core.bookState(1, rig.now) && 1 == snapshotsWith({ one->frames.back() }, "\"stale\":true"));
    CHECK(MdBookState::FRESH == rig.core.bookState(2, rig.now) && MdBookState::FRESH == rig.core.bookState(3, rig.now) &&
        before == two->frames.size());
    CHECK(!failing(marketDataBookConditions(rig.status(), rig.now, bounds)).empty());
    rig.data(snapshot(1, 101, 1, {}, {}));
    CHECK(failing(marketDataBookConditions(rig.status(), rig.now, bounds)).empty());
}

// One unreadable frame and a minute after it, with the full books coming every 10 s: no client is told that a book is
// stale, and no ladder starts again.
TEST(md_unreadable_frame_keeps_the_books)
{
    const MarketDataReadyBounds bounds{ 10'000, 15'000 };
    Rig rig;
    auto client = rig.client(1, 2);
    rig.up(1);
    rig.egress(JAVA_CLUSTER_HEARTBEAT_V13);
    std::int64_t version = 100;
    for (const int id : { 1, 2, 3 })
    {
        rig.data(snapshot(id, version, 1, BID_A, {}));
    }
    const std::size_t before = client->frames.size();
    const std::uint64_t resets = rig.stats.termResets.load();
    std::vector<std::uint8_t> frame = lastTrade(1);
    frame.resize(20);
    rig.raw(frame);
    for (int i = 1; i <= 60; ++i)
    {
        rig.now += 1000 * MS;
        rig.egress(JAVA_CLUSTER_HEARTBEAT_V13);
        rig.data(delta(2, version, version + 1, 1, { { 100'000'000, 5 + i, 2, 0, 1 } }));
        version++;
        if (5 == i % 10)
        {
            for (const int id : { 1, 2, 3 })
            {
                rig.data(snapshot(id, 2 == id ? version : 100, 1, BID_A, {}));
            }
        }
        rig.core.doWork(rig.now);
        for (const int id : { 1, 2, 3 })
        {
            CHECK_MSG(MdBookState::FRESH == rig.core.bookState(id, rig.now),
                "one unreadable frame emptied the books after " + std::to_string(i) + " s");
        }
        CHECK(failing(marketDataBookConditions(rig.status(), rig.now, bounds)).empty() == (i >= 5));
    }
    CHECK(0 == snapshotsWith(since(client, before), "\"stale\":true") && resets == rig.stats.termResets.load());
}

// The ME sends a market's last trade before its book. The clients get the same frames in either order.
TEST(md_frames_match_sent)
{
    CHECK(std::string(MARKET_DATA_ORDER_SCHEMA_SHA256) == MATCH_FRAMES_ORDER_SCHEMA_SHA256);
    // 100 to 200 in steps of 1; an untouched market, five orders, three changes, a trade
    const std::vector<std::string> early = {
        R"("bids":[],"asks":[])",
        R"("bids":[{"price":"110","quantity":"2.5","orderCount":2},{"price":"109","quantity":"1","orderCount":1}],)"
        R"("asks":[{"price":"120","quantity":"3","orderCount":1},{"price":"121","quantity":"4","orderCount":1}])",
        R"("changes":[{"price":"111","quantity":"1.5","orderCount":1,"side":"BID","updateType":"NEW_LEVEL"},)"
        R"({"price":"120","quantity":"4","orderCount":2,"side":"ASK","updateType":"UPDATE_LEVEL"},)"
        R"({"price":"121","quantity":"0","orderCount":0,"side":"ASK","updateType":"DELETE_LEVEL"}])",
        R"("changes":[{"price":"111","quantity":"1","orderCount":1,"side":"BID","updateType":"UPDATE_LEVEL"}])",
    };
    const std::vector<std::string> late = {
        R"("bids":[{"price":"111","quantity":"1","orderCount":1},{"price":"110","quantity":"2.5","orderCount":2},)"
        R"({"price":"109","quantity":"1","orderCount":1}],"asks":[{"price":"120","quantity":"4","orderCount":2}])",
    };
    const auto play = [](const std::vector<MatchFrame> &frames, Rig &rig) {
        auto client = rig.client(1, 3);
        rig.up(1);
        rig.egress(mdlive::heartbeatOf(77)); // the epoch of the captured frames
        client->frames.clear();
        for (const MatchFrame &f : frames)
        {
            rig.raw(f.bytes); // as they are: nothing of them is written here
        }
        return client->frames;
    };
    for (const bool first : { true, false })
    {
        const std::vector<MatchFrame> &sent = first ? MATCH_EARLY : MATCH_LATE;
        const std::vector<std::string> &levels = first ? early : late;
        Rig rig;
        const std::vector<Captured> got = play(sent, rig);
        std::vector<MatchFrame> books;
        for (const MatchFrame &f : sent)
        {
            if (30 != f.templateId)
            {
                books.push_back(f);
            }
        }
        CHECK(1 == rig.stats.lastTrades.load() && sent.size() == books.size() + 1);
        CHECK_MSG(got.size() == books.size() && levels.size() == books.size(), std::to_string(got.size()) + " frames");
        for (std::size_t i = 0; i < got.size() && i < books.size() && i < levels.size(); ++i)
        {
            const std::string &t = got[i].text;
            CHECK_MSG((22 == books[i].templateId ? FrameType::BOOK_SNAPSHOT : FrameType::BOOK_DELTA) == got[i].type, t);
            CHECK_MSG(t.find(levels[i]) != std::string::npos, t);
            CHECK_MSG(t.find("\"bookVersion\":" + std::to_string(books[i].bookVersion) + ",") != std::string::npos, t);
            CHECK_MSG(t.find("\"timestamp\":" + std::to_string(books[i].sentAtUs)) != std::string::npos, t);
        }
        CHECK(MdBookState::FRESH == rig.core.bookState(3, rig.now) && 0 == rig.stats.breaks.load());

        // the trade behind its book instead of before it: a client is sent the same
        std::vector<MatchFrame> swapped = sent;
        for (std::size_t i = 0; i + 1 < swapped.size(); ++i)
        {
            if (30 == swapped[i].templateId)
            {
                std::swap(swapped[i], swapped[i + 1]);
                break;
            }
        }
        CHECK(30 == swapped.back().templateId);
        Rig other;
        const std::vector<Captured> same = play(swapped, other);
        CHECK(same.size() == got.size());
        for (std::size_t i = 0; i < same.size() && i < got.size(); ++i)
        {
            CHECK(same[i].text == got[i].text);
        }
    }
    // the root block as it was with 16 bytes more, under the same version number: refused, no field of it is shown
    Rig rig;
    std::vector<MatchFrame> old = { MATCH_EARLY[1] };
    old[0].bytes[0] = static_cast<std::uint8_t>(old[0].bytes[0] + 16);
    old[0].bytes.insert(old[0].bytes.begin() + 36, 16, std::uint8_t{ 0 });
    const std::vector<Captured> shown = play(old, rig);
    CHECK(MdBookState::FRESH != rig.core.bookState(3, rig.now));
    for (const Captured &c : shown)
    {
        CHECK_MSG(c.text.find("\"price\"") == std::string::npos, c.text);
    }
}

// The trade comes before the book it made; a client sees nothing of that order.
TEST(md_last_trade_before_the_book)
{
    std::vector<std::string> out[2];
    for (const bool first : { true, false })
    {
        Rig rig;
        auto client = rig.client(1, 1);
        rig.up(1);
        rig.egress(JAVA_CLUSTER_HEARTBEAT_V13);
        for (const std::int64_t term : { 1, 2 }) // the start, and a new leader
        {
            for (const int id : { 1, 2, 3 })
            {
                if (first)
                {
                    rig.data(lastTrade(id), term);
                }
                rig.data(snapshot(id, 100 * term, 1, BID_A, {}), term);
                if (!first)
                {
                    rig.data(lastTrade(id), term);
                }
            }
        }
        CHECK(6 == rig.stats.lastTrades.load() && MdBookState::FRESH == rig.core.bookState(1, rig.now));
        for (const Captured &c : client->frames)
        {
            out[first ? 0 : 1].push_back(c.text);
        }
    }
    CHECK_MSG(out[0] == out[1], "the order of the last trade and the book shows");
}

TEST(md_subscribe_order_and_actions)
{
    Rig rig;
    rig.egress(JAVA_CLUSTER_HEARTBEAT_V13);
    rig.data(JAVA_BOOK_SNAPSHOT_20x20);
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
    rig.data(JAVA_BOOK_SNAPSHOT_20x20);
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
    rig.up(1);
    rig.egress(JAVA_CLUSTER_HEARTBEAT_V13);
    // heartbeats only: me_session holds, book_fresh does not (no snapshot of any expected market)
    Status s = rig.status();
    CHECK(failing(marketDataSessionConditions(s, rig.now, bounds)).empty());
    CHECK_MSG((failing(marketDataBookConditions(s, rig.now, bounds)) == std::vector<std::string>{ "book_fresh" }),
        "ready with no market snapshot");
    // market 3 only: 1 and 2 are still no_snapshot
    rig.data(JAVA_BOOK_SNAPSHOT_20x20);
    s = rig.status();
    CHECK(MdBookState::NO_SNAPSHOT == mdBookState(s.mdMarkets[0], rig.now, bounds));
    CHECK(!failing(marketDataBookConditions(s, rig.now, bounds)).empty());
    rig.data(snapshot(1, 10, 1, { { 100'000'000, 1, 1 } }, {}));
    rig.data(snapshot(2, 0x77, 1, {}, {})); // a versioned empty book
    s = rig.status();
    CHECK(failing(marketDataBookConditions(s, rig.now, bounds)).empty());
    // later: without a full book of its own every market turns stale, the empty one too, whatever else arrives
    rig.now += 16'000 * MS;
    rig.egress(JAVA_CLUSTER_HEARTBEAT_V13);
    rig.data(lastTrade(1));
    rig.core.doWork(rig.now);
    s = rig.status();
    CHECK(MdBookState::STALE == mdBookState(s.mdMarkets[0], rig.now, bounds));
    CHECK(MdBookState::STALE == mdBookState(s.mdMarkets[1], rig.now, bounds));
    CHECK(3 == rig.stats.booksStale.load());
    // the full /ready names the trade path this build does not have
    const auto all = failing(marketDataReadyConditions(s, rig.now, bounds));
    CHECK((all == std::vector<std::string>{ "book_fresh", "journal_attached", "journal_fresh", "history_writable" }));
    // no heartbeat for the stale time: no me_session
    rig.now += 11'000 * MS;
    s = rig.status();
    CHECK(!failing(marketDataSessionConditions(s, rig.now, bounds)).empty());
}

// An ME of another order schema version turns readiness red by name, on the session (its dropped templates included) and
// on the stream; nothing of its frames is read, and the first frame of this build's version there clears it.
TEST(md_readiness_unknown_match_version)
{
    Rig rig;
    const MarketDataReadyBounds bounds{ 10'000, 15'000 };
    const std::uint16_t next = cluster_tools::sbe_adapter::forwarder_codec::MATCH_VERSION + 1;
    rig.up(1);
    rig.egress(JAVA_CLUSTER_HEARTBEAT_V13);
    CHECK(failing(marketDataSessionConditions(rig.status(), rig.now, bounds)).empty());
    const auto red = [&] {
        const Status s = rig.status();
        CHECK(next == s.mdUnknownVersion && 0 == rig.stats.snapshots.load());
        CHECK((failing(marketDataSessionConditions(s, rig.now, bounds)) == std::vector<std::string>{ "match_version" }));
        CHECK((failing(marketDataBookConditions(s, rig.now, bounds)) == std::vector<std::string>{ "match_version", "book_fresh" }));
    };
    for (std::vector<std::uint8_t> frame : { mdlive::heartbeatOf(mdlive::heartbeatEpoch()), opaque(29) })
    {
        put<std::uint16_t>(frame, 6, next);
        rig.egress(frame);
        red();
        rig.egress(JAVA_CLUSTER_HEARTBEAT_V13);
        CHECK(failing(marketDataSessionConditions(rig.status(), rig.now, bounds)).empty());
    }
    auto book = JAVA_BOOK_SNAPSHOT_20x20;
    put<std::uint16_t>(book, 6, next);
    rig.data(book);
    red();
    rig.egress(JAVA_CLUSTER_HEARTBEAT_V13); // the session does not speak for the stream
    red();
    rig.data(lastTrade(1));
    CHECK(failing(marketDataSessionConditions(rig.status(), rig.now, bounds)).empty());
}

// The two livenesses are apart. Thirty seconds of market data and no session frame: me_session goes (three times
// MD_EGRESS_STALE_MS) although the books are fresh; any frame of the session's term
// brings it back, one of an ended term does not.
TEST(md_readiness_session_and_stream_liveness)
{
    Rig rig;
    MarketDataReadyBounds bounds{ 10'000, 15'000 };
    rig.up(2);
    rig.egress(JAVA_CLUSTER_HEARTBEAT_V13);
    for (int i = 0; i < 30; ++i)
    {
        rig.now += 1000 * MS;
        rig.data(snapshot(1, 100 + i, 1, BID_A, {}));
        rig.data(snapshot(2, 0x77, 1, {}, {}));
        rig.data(snapshot(3, 200 + i, 1, BID_A, {}));
        rig.core.doWork(rig.now);
    }
    const auto book = [&] { return failing(marketDataBookConditions(rig.status(), rig.now, bounds)); };
    CHECK_MSG((book() == std::vector<std::string>{ "me_session" }), "market data held me_session");
    rig.egress(opaque(29), 1);
    CHECK((book() == std::vector<std::string>{ "me_session" }));
    rig.egress(opaque(29), 2);
    CHECK_MSG(book().empty(), "me_session lost with a frame of the session");
}

// The ME repeats the full book of every listed market each 10 s, an empty one too: a silent empty book is stale like any
// other, however much the other markets send, and its next full book makes it fresh.
TEST(md_readiness_empty_book_goes_stale)
{
    for (const std::int64_t version : { 0x77, 0 }) // emptied by its orders, and never touched
    {
        Rig rig({ 1, 2 });
        const MarketDataReadyBounds bounds{ 10'000, 15'000 };
        const auto ready = [&] { return failing(marketDataBookConditions(rig.status(), rig.now, bounds)).empty(); };
        auto client = rig.client(1, 2);
        rig.up(1);
        rig.egress(JAVA_CLUSTER_HEARTBEAT_V13);
        rig.data(snapshot(1, 100, 1, BID_A, {}));
        rig.data(snapshot(2, version, 1, {}, {}));
        CHECK(ready());
        for (int i = 1; i <= 16; ++i)
        {
            rig.now += 1000 * MS;
            rig.egress(JAVA_CLUSTER_HEARTBEAT_V13);
            rig.data(snapshot(1, 100 + i, 1, BID_A, {}));
            rig.core.doWork(rig.now);
            CHECK_MSG(ready() == (i < 15), "a silent empty book is taken for fresh");
        }
        CHECK(MdBookState::STALE == rig.core.bookState(2, rig.now) && MdBookState::FRESH == rig.core.bookState(1, rig.now));
        CHECK(1 == rig.stats.booksStale.load() && 1 == snapshotsWith({ client->frames.back() }, "\"stale\":true"));
        rig.data(snapshot(2, version, 1, {}, {}));
        rig.core.doWork(rig.now);
        CHECK(MdBookState::FRESH == rig.core.bookState(2, rig.now) && ready() && 0 == rig.stats.booksStale.load());
        CHECK(0 == snapshotsWith({ client->frames.back() }, "\"stale\":true"));
    }
}

// A Status copy takes the market slots in use, and a shorter list leaves nothing of the longer one behind.
TEST(md_status_copies_the_market_slots_in_use)
{
    Status few;
    Status many;
    few.mdMarkets[1].ladderOk = true;
    many.mdMarkets[499].ladderOk = true;
    Status copy = many;
    CHECK(500 == copy.mdMarkets.size() && std::as_const(copy).mdMarkets[499].ladderOk);
    copy = few;
    CHECK(2 == copy.mdMarkets.size() && std::as_const(copy).mdMarkets[1].ladderOk);
    CHECK(!std::as_const(copy).mdMarkets[499].ladderOk);
    CHECK(0 == Status{}.mdMarkets.size());
}

// ServedMarkets keeps its ids in several words: each id is its own, the last ids of a word and the first of the next
// included.
TEST(md_served_set_of_500_markets)
{
    ServedMarkets served({});
    std::vector<int> want;
    for (const int id : { 500, 1, 64, 65, 128, 129, 499 })
    {
        CHECK(!served.has(id));
        CHECK(served.add(id));
        CHECK(!served.add(id));
        want.push_back(id);
    }
    std::sort(want.begin(), want.end());
    CHECK(served.ids() == want);
    for (const std::int64_t id : { std::int64_t{ 0 }, std::int64_t{ -1 }, std::int64_t{ 501 }, INT64_MAX })
    {
        CHECK(!served.add(id) && !served.has(id));
    }
    for (int id = 1; id <= 500; ++id)
    {
        CHECK(served.add(id) == (want.end() == std::find(want.begin(), want.end(), id)));
    }
    CHECK(500 == served.ids().size());
}

// A listed market nobody has used: without a full book it is not ready; with one, version 0 and no level, it is an empty
// book and not a missing one. Its first change comes as a full book.
TEST(md_untouched_market_is_an_empty_book)
{
    Rig rig({ 1, 2 });
    const MarketDataReadyBounds bounds{ 10'000, 15'000 };
    const auto ready = [&] { return failing(marketDataBookConditions(rig.status(), rig.now, bounds)).empty(); };
    auto client = rig.client(1, 2);
    rig.up(1);
    rig.egress(JAVA_CLUSTER_HEARTBEAT_V13);
    rig.data(snapshot(1, 0, 1, {}, {}));
    CHECK(MdBookState::NO_SNAPSHOT == rig.core.bookState(2, rig.now) && !ready());
    rig.data(snapshot(2, 0, 1, {}, {}));
    CHECK_MSG(MdBookState::FRESH == rig.core.bookState(2, rig.now) && ready(), "an untouched market is not ready");
    CHECK(1 == snapshotsWith({ client->frames.back() }, "\"bids\":[],\"asks\":[],\"bookVersion\":0") &&
        0 == snapshotsWith({ client->frames.back() }, "stale"));
    auto late = rig.client(3, 2); // a later subscription gets the same
    CHECK(2 <= late->frames.size() && 0 == snapshotsWith(late->frames, "stale"));
    // the first order
    const std::size_t before = client->frames.size();
    rig.data(snapshot(2, 50, 1, BID_A, {}));
    rig.data(delta(2, 50, 51, 1, { { 100'000'000, 2, 2, 0, 1 } }));
    CHECK(before + 2 == client->frames.size() && FrameType::BOOK_DELTA == client->frames.back().type && ready());
}

// A reader that came back on its old address can receive the backlog of its former stream after the first frames of the
// new one, in the same term: nothing older than the book held is shown, and the good book does not break.
TEST(md_stream_old_frames_of_the_same_term)
{
    Rig rig;
    auto client = rig.client(1, 1);
    rig.up(4);
    rig.egress(JAVA_CLUSTER_HEARTBEAT_V13);
    rig.data(snapshot(1, 200, 1, BID_B, {}));
    const std::size_t before = client->frames.size();
    rig.data(snapshot(1, 0, 1, {}, {}));
    rig.data(snapshot(1, 150, 1, BID_A, {}));
    rig.data(delta(1, 150, 151, 1, { { 100'000'000, 9, 9, 0, 1 } }));
    CHECK_MSG(before == client->frames.size() && 3 == rig.stats.oldFrames.load() && 0 == rig.stats.breaks.load(),
        "a book moved back");
    rig.data(delta(1, 200, 201, 1, { { 150'000'000, 8, 2, 0, 1 } }));
    CHECK(before + 1 == client->frames.size() && MdBookState::FRESH == rig.core.bookState(1, rig.now));
    // old frames are no sign of life
    rig.now += 16'000 * MS;
    rig.data(snapshot(1, 150, 1, BID_A, {}));
    CHECK(MdBookState::STALE == rig.core.bookState(1, rig.now));
}

// ME egress paused with the session kept open: no book frame and no heartbeat for the stale time clears book_fresh and
// /ready/book (the pid lives); the next snapshots clear it, twice
TEST(md_readiness_egress_paused)
{
    Rig rig;
    MarketDataReadyBounds bounds{ 10'000, 15'000 };
    rig.up(1);
    for (int round = 0; round < 2; ++round)
    {
        rig.egress(JAVA_CLUSTER_HEARTBEAT_V13);
        rig.data(snapshot(1, 10 + round, 1, { { 100'000'000, 1, 1 } }, {}));
        rig.data(snapshot(2, 20 + round, 1, { { 100'000'000, 1, 1 } }, {}));
        rig.data(snapshot(3, 30 + round, 1, { { 100'000'000, 1, 1 } }, {}));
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
    rig.data(snapshot(1, 10, 1, { { 100'000'000, 1, 1 } }, {}));
    CHECK(-1 == rig.stats.inputMarkNs.load());
    auto o = rig.client(1, 3);
    rig.data(JAVA_BOOK_SNAPSHOT_20x20);
    CHECK(rig.now == rig.stats.inputMarkNs.load());
    rig.now += 5 * MS;
    rig.data(JAVA_BOOK_SNAPSHOT_20x20);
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
            CHECK(isNum(o, "fromVersion") && isNum(o, "timestamp"));
            CHECK_MSG(!o.contains("bidVersion") && !o.contains("askVersion"), "a side version in a book frame: " + c.text);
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
