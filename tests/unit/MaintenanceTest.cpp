// T0 rows of the maintenance notice: every answer of PUT and DELETE /maintenance/<cluster> over the real admin listener,
// the strict body, the log line of a call, and what the engine frame shows: the notice, its time kept over renewals, a
// replaced node, its end with nothing else changing, and nothing hidden by it.

#include <chrono>
#include <cstdint>
#include <functional>
#include <optional>
#include <string>
#include <thread>
#include <vector>

#include <boost/json.hpp>

#include "CapturedStderr.h"
#include "Check.h"
#include "HttpClient.h"

#include "EnginePoller.h"
#include "Maintenance.h"
#include "gateway/common/Admin.h"

using namespace openexchange::gateway;
namespace st = openexchange::gateway::stream;
namespace en = openexchange::gateway::stream::engine;
namespace json = boost::json;
namespace rt = cluster_tools::runtime;
using gwtest::httpCall;

namespace {

constexpr const char *CORE = "/maintenance/core";
constexpr const char *ME = "/maintenance/matchingEngine";
constexpr const char *GOOD = R"({"nodeId":1,"ttlSeconds":90})";

// Nodes nobody answers for: port 1 of loopback refuses at once.
st::EnginePollerSettings settings(bool withMe = true)
{
    st::EnginePollerSettings s;
    s.coreNodes = { { 0, "127.0.0.1", 1 }, { 1, "127.0.0.1", 1 }, { 2, "127.0.0.1", 1 } };
    if (withMe)
    {
        s.meNodes = { { 7, "127.0.0.1", 1 } };
    }
    s.pollMs = 60'000; // a running poller makes one round, so a later frame has another cause
    s.timeoutMs = 500;
    s.frameMinMs = 1;
    return s;
}

struct Rig
{
    explicit Rig(st::EnginePollerSettings s = settings()) : ring(st::ENGINE_RING_CELLS), poller(std::move(s), ring, stats) {}

    std::optional<json::object> frame() // the newest engine frame handed over
    {
        std::optional<json::object> out;
        st::EngineOut o;
        while (ring.tryPop(o))
        {
            if (st::EngineOut::Kind::STATUS == o.kind)
            {
                out = json::parse(*o.text).as_object();
            }
        }
        return out;
    }

    st::EngineRing ring;
    st::EngineStats stats;
    st::EnginePoller poller;
};

// The admin listener as oe-stream runs it: the notices, and the GET-only admin endpoints behind them.
class Admin
{
public:
    explicit Admin(st::EnginePoller &poller) :
        m_server([&poller](const AdminRequest &r) {
            if (auto answered = st::maintenanceCommand(r, poller))
            {
                return *answered;
            }
            AdminView view;
            view.role = Role::STREAM;
            return adminRoute(rt::HttpRequest{ r.method, r.target }, view);
        }, "STREAM_ADMIN_BIND")
    {
        std::string error;
        CHECK_MSG(m_server.bind("127.0.0.1", 0, error), error);
        m_thread = std::thread([this] { m_server.run(); });
    }
    ~Admin()
    {
        m_server.shutdown();
        m_thread.join();
    }
    std::uint16_t port() const { return m_server.boundPort(); }

private:
    AdminServer m_server;
    std::thread m_thread;
};

const json::value &notice(const json::object &frame, const char *cluster)
{
    return frame.at(cluster).at("maintenance");
}

}

TEST(maintenance_status_codes)
{
    Rig rig(settings(false));
    Admin admin(rig.poller);
    const auto call = [&](const std::string &method, const std::string &target, const std::string &body = "",
                          const std::string &type = "application/json") {
        const auto r = httpCall(admin.port(), method, target, body, {}, type);
        CHECK_MSG(r.error.empty(), method + " " + target + ": " + r.error);
        return r;
    };
    const auto taken = call("PUT", CORE, GOOD);
    CHECK(204 == taken.status && taken.body.empty());
    CHECK(0 == taken.headers.count("content-length") && 0 == taken.headers.count("content-type"));
    CHECK(204 == call("PUT", CORE, R"({"ttlSeconds":900,"nodeId":null})").status);
    CHECK(204 == call("PUT", CORE, R"({"nodeId":0,"ttlSeconds":1})").status);
    CHECK(204 == call("DELETE", CORE).status);
    CHECK(204 == call("DELETE", CORE).status); // there is none
    CHECK(404 == call("PUT", ME, GOOD).status); // not configured
    CHECK(404 == call("DELETE", ME).status);
    for (const char *path : { "/maintenance", "/maintenance/", "/maintenance/core/", "/maintenance/core/x",
             "/maintenance/Core", "/maintenancecore" })
    {
        CHECK_MSG(404 == call("PUT", path, GOOD).status, path);
    }
    for (const char *method : { "GET", "POST", "PATCH" })
    {
        CHECK_MSG(405 == call(method, CORE).status, method);
    }
    CHECK(400 == call("PUT", std::string(CORE) + "?x=1", GOOD).status);
    CHECK(400 == call("PUT", std::string(CORE) + "?", GOOD).status);
    CHECK(400 == call("DELETE", std::string(CORE) + "?", "").status);
    CHECK(400 == call("DELETE", CORE, GOOD).status);
    // 1024 bytes are read, 1025 are not
    const std::string good = GOOD;
    CHECK(204 == call("PUT", CORE, good + std::string(1024 - good.size(), ' ')).status);
    CHECK(413 == call("PUT", CORE, good + std::string(1025 - good.size(), ' ')).status);
    CHECK(413 == call("PUT", CORE, std::string(300'000, 'x')).status);
    // the endpoints that were there answer as before
    CHECK(200 == call("GET", "/metrics").status);
    CHECK("503" == std::to_string(call("GET", "/health").status));
    CHECK(405 == call("PUT", "/health", GOOD).status);
    CHECK(405 == call("POST", "/ready", std::string(2000, 'x')).status);
    CHECK(400 == call("GET", "/health?").status);
}

TEST(maintenance_strict_body)
{
    Rig rig;
    Admin admin(rig.poller);
    for (const char *body : { "", "{}", "[]", "null", "nodeId=1", R"({"nodeId":1})", R"({"ttlSeconds":90})",
             R"({"nodeId":1,"ttlSeconds":90,"reason":"x"})", R"({"nodeId":1,"ttlSeconds":90,"nodeId":1})",
             R"({"nodeId":1,"nodeId":2,"ttlSeconds":90})", R"({"nodeId":1,"ttlSeconds":90,"ttlSeconds":90})",
             R"({"NodeId":1,"ttlSeconds":90})", R"({"nodeId":"1","ttlSeconds":90})", R"({"nodeId":true,"ttlSeconds":90})",
             R"({"nodeId":1.0,"ttlSeconds":90})", R"({"nodeId":[1],"ttlSeconds":90})", R"({"nodeId":1,"ttlSeconds":"90"})",
             R"({"nodeId":1,"ttlSeconds":90.5})", R"({"nodeId":1,"ttlSeconds":null})", R"({"nodeId":1,"ttlSeconds":0})",
             R"({"nodeId":1,"ttlSeconds":-1})", R"({"nodeId":1,"ttlSeconds":901})",
             R"({"nodeId":1,"ttlSeconds":18446744073709551615})", R"({"nodeId":3,"ttlSeconds":90})",
             R"({"nodeId":-1,"ttlSeconds":90})", R"({"nodeId":7,"ttlSeconds":90})", // 7 is the other cluster's
             R"({"nodeId":18446744073709551615,"ttlSeconds":90})", R"({"nodeId":1,"ttlSeconds":90} x)" })
    {
        const auto r = httpCall(admin.port(), "PUT", CORE, body);
        CHECK_MSG(400 == r.status, std::string(body) + " -> " + std::to_string(r.status) + " " + r.error);
    }
    CHECK(400 == httpCall(admin.port(), "PUT", CORE, GOOD, {}, "text/plain").status);
    CHECK(400 == httpCall(admin.port(), "PUT", CORE, GOOD, {}, "").status);
    CHECK(400 == httpCall(admin.port(), "PUT", CORE, GOOD, { { "Content-Type", "application/json" } }).status);
    rig.poller.roundOnce(1'000'000, 10'000);
    const auto f = rig.frame();
    CHECK(f && notice(*f, "core").is_null()); // nothing refused was kept
    CHECK(204 == httpCall(admin.port(), "PUT", ME, R"({"nodeId":7,"ttlSeconds":90})").status);
}

TEST(maintenance_only_from_loopback)
{
    Rig rig;
    AdminRequest r;
    r.method = "PUT";
    r.target = CORE;
    r.contentTypes = { "application/json" };
    r.body = GOOD;
    r.peer = "10.0.0.9";
    for (const char *method : { "PUT", "DELETE", "GET" })
    {
        r.method = method;
        CHECK_MSG(403 == st::maintenanceCommand(r, rig.poller)->status, method);
    }
    r.bodyTooLarge = true;
    CHECK(403 == st::maintenanceCommand(r, rig.poller)->status);
    rig.poller.roundOnce(1'000'000, 10'000);
    const auto f = rig.frame();
    CHECK(f && notice(*f, "core").is_null());
    r.target = "/health";
    CHECK(!st::maintenanceCommand(r, rig.poller)); // not a notice: the admin endpoints answer it, from any peer
}

TEST(maintenance_every_call_is_one_log_line)
{
    Rig rig;
    const auto line = [&](const std::string &method, const std::string &body) {
        return gwtest::capturedStderr(true, [&] {
            AdminRequest r{ method, CORE, { "application/json" }, body, false, "127.0.0.1", true };
            st::maintenanceCommand(r, rig.poller);
        });
    };
    const std::string taken = line("PUT", GOOD);
    CHECK_MSG("<6>maintenance: 204 to PUT /maintenance/core from 127.0.0.1, body: "
              "{\\\"nodeId\\\":1,\\\"ttlSeconds\\\":90}\n" == taken, taken);
    const std::string gone = line("DELETE", "");
    CHECK_MSG("<6>maintenance: 204 to DELETE /maintenance/core from 127.0.0.1, body: (none)\n" == gone, gone);
    const std::string refused = line("PUT", "a\nb" + std::string(1021, '\x01'));
    CHECK_MSG(0 == refused.find("<4>maintenance: 400 (the body must be one JSON object) to PUT "), refused);
    CHECK_MSG(refused.size() - 1 == refused.find('\n') && refused.size() > 6 * 1021, refused); // one line, all of it
}

TEST(maintenance_frame_follows_the_notice)
{
    Rig rig;
    std::int64_t ms = 10'000;
    const auto round = [&](std::int64_t atMs) {
        ms = atMs;
        rig.poller.roundOnce(ms * 1000, ms);
        return rig.frame();
    };
    const auto first = round(10'000);
    CHECK(first && notice(*first, "core").is_null() && notice(*first, "matchingEngine").is_null());

    rig.poller.setNotice(en::Flavor::CORE, 1, 90, 11'000'000, 11'000);
    const auto shown = round(12'000);
    CHECK(shown && 2 == notice(*shown, "core").as_object().size());
    CHECK(shown && 1 == notice(*shown, "core").at("nodeId").as_int64());
    CHECK(shown && 11'000'000 == notice(*shown, "core").at("sinceUs").as_int64());
    CHECK(shown && notice(*shown, "matchingEngine").is_null());
    // it hides nothing: without the notice the frame is the first one
    if (first && shown)
    {
        json::object without = *shown;
        without.at("core").as_object().at("maintenance") = nullptr;
        CHECK(without == *first);
    }

    // a renewal changes nothing in the frame, and moves the end from 101'000 to 131'000
    rig.poller.setNotice(en::Flavor::CORE, 1, 90, 41'000'000, 41'000);
    CHECK(!round(42'000));
    CHECK(!round(102'000));
    // another node, then none: the first notice's time stays
    rig.poller.setNotice(en::Flavor::CORE, 2, 90, 103'000'000, 103'000);
    const auto other = round(104'000);
    CHECK(other && 2 == notice(*other, "core").at("nodeId").as_int64());
    CHECK(other && 11'000'000 == notice(*other, "core").at("sinceUs").as_int64());
    rig.poller.setNotice(en::Flavor::CORE, std::nullopt, 10, 105'000'000, 105'000);
    const auto cluster = round(106'000);
    CHECK(cluster && notice(*cluster, "core").at("nodeId").is_null());
    CHECK(cluster && 11'000'000 == notice(*cluster, "core").at("sinceUs").as_int64());
    // it ends at 115'000, and a notice after the end has a time of its own, also when no round saw the end
    CHECK(!round(114'999));
    const auto ended = round(115'000);
    CHECK(ended && notice(*ended, "core").is_null());
    rig.poller.setNotice(en::Flavor::CORE, 0, 1, 116'000'000, 116'000);
    rig.poller.setNotice(en::Flavor::CORE, 0, 1, 117'000'000, 117'000);
    const auto next = round(117'500);
    CHECK(next && 117'000'000 == notice(*next, "core").at("sinceUs").as_int64());
    // each cluster has its own
    rig.poller.setNotice(en::Flavor::MATCHING_ENGINE, 7, 90, 118'000'000, 118'000);
    rig.poller.clearNotice(en::Flavor::CORE);
    const auto me = round(118'100);
    CHECK(me && notice(*me, "core").is_null() && 7 == notice(*me, "matchingEngine").at("nodeId").as_int64());
    rig.poller.clearNotice(en::Flavor::MATCHING_ENGINE);
    const auto none = round(118'200);
    CHECK(none && first && *none == *first);
}

// On the running poller, between two rounds a minute apart: the notice, its withdrawal and its end each let a frame out.
TEST(maintenance_lets_a_frame_out_by_itself)
{
    Rig rig;
    const auto waitFrame = [&](std::int64_t boundMs) {
        const auto t0 = std::chrono::steady_clock::now();
        std::optional<json::object> f;
        while (!(f = rig.frame()) && std::chrono::steady_clock::now() - t0 < std::chrono::milliseconds(boundMs))
        {
            std::this_thread::sleep_for(std::chrono::milliseconds(2));
        }
        return std::make_pair(f, std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::steady_clock::now() - t0).count());
    };
    rig.poller.setNotice(en::Flavor::CORE, 0, 90); // before the start, as the admin bind allows
    rig.poller.start();
    const auto boot = waitFrame(2000).first;
    CHECK(boot && 0 == notice(*boot, "core").at("nodeId").as_int64());
    while (0 == rig.stats.rounds.load())
    {
        std::this_thread::sleep_for(std::chrono::milliseconds(2));
    }
    waitFrame(300); // the one round's frame (every node unreachable)

    rig.poller.clearNotice(en::Flavor::CORE);
    const auto cleared = waitFrame(2000);
    CHECK(cleared.first && notice(*cleared.first, "core").is_null());
    CHECK_MSG(cleared.second < 500, "the withdrawal took " + std::to_string(cleared.second) + " ms");
    rig.poller.setNotice(en::Flavor::CORE, 1, 1);
    const auto shown = waitFrame(2000);
    CHECK(shown.first && 1 == notice(*shown.first, "core").at("nodeId").as_int64());
    CHECK_MSG(shown.second < 500, "the notice took " + std::to_string(shown.second) + " ms");
    const auto ended = waitFrame(3000);
    CHECK(ended.first && cleared.first && *ended.first == *cleared.first);
    CHECK_MSG(ended.second >= 800 && ended.second < 1500, "a 1 s notice left after " + std::to_string(ended.second) + " ms");
    CHECK(1 == rig.stats.rounds.load());
    rig.poller.stop(1000);
}
