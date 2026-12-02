#ifndef GATEWAY_TESTS_STREAM_RIG_H
#define GATEWAY_TESTS_STREAM_RIG_H

// StreamRig - StreamCore against a model of the core (FakeCore, CoreModel.h) and model clients (FakeOutlet + Client).
//
// Client reads one connection's frames in order and keeps the state a UI would: the open orders (snapshot, then order
// frames), the fills, the balances, the resyncs, the last eventSeq seen. It flags a duplicate (an order frame at or below
// the snapshot's asOf, or a seq seen twice).

#include <cstdint>
#include <deque>
#include <map>
#include <memory>
#include <set>
#include <string>
#include <vector>

#include <boost/json.hpp>

#include "Check.h"
#include "CoreModel.h"
#include "StreamCore.h"
#include "gateway/common/Rest.h"

namespace gwtest { namespace stream_rig {

namespace st = openexchange::gateway::stream;
namespace gs = openexchange::gateway::session;
namespace wire = openexchange::gateway::wire;
namespace money = openexchange::gateway::wire::money;
namespace json = boost::json;

constexpr std::int64_t MS = 1'000'000LL;
using core_model::SCALE;
using core_model::FakeCore;

class FakeOutlet : public st::Outlet
{
public:
    bool offer(const st::Text &frame) override
    {
        if (isClosed || static_cast<std::int64_t>(frames.size() - read) >= capacity)
        {
            return false;
        }
        frames.push_back(*frame);
        if (!paused)
        {
            read = frames.size(); // a reading client takes each frame off the socket as it is written
        }
        return true;
    }
    std::int64_t unwrittenMessages() const override { return static_cast<std::int64_t>(frames.size() - read); }
    std::int64_t unwrittenBytes() const override
    {
        std::int64_t n = 0;
        for (std::size_t i = read; i < frames.size(); ++i)
        {
            n += static_cast<std::int64_t>(frames[i].size());
        }
        return n;
    }
    void close(std::uint16_t code, const char *) override
    {
        closeCode = code;
        isClosed = true;
    }
    bool closed() const override { return isClosed; }

    std::vector<std::string> frames;
    std::size_t read = 0;            // frames the client took off the socket
    std::int64_t capacity = 1 << 20; // frames the writer holds unwritten at most
    bool paused = false;             // the client stopped reading
    std::uint16_t closeCode = 0;
    bool isClosed = false;
};

// One client: its state as a UI would keep it from the frames.
class Client
{
public:
    explicit Client(std::shared_ptr<FakeOutlet> o) : out(std::move(o)) {}

    void take()
    {
        if (out->paused)
        {
            return;
        }
        for (; cursor < out->frames.size(); ++cursor)
        {
            onFrame(out->frames[cursor]);
        }
        out->read = std::max(out->read, out->frames.size());
    }

    void onFrame(const std::string &text)
    {
        const json::object o = json::parse(text).as_object();
        const std::string type(o.at("type").as_string());
        types.push_back(type);
        if ("snapshot" == type && "orders" == o.at("channel").as_string())
        {
            orders.clear();
            for (const json::value &v : o.at("orders").as_array())
            {
                orders[std::stoll(std::string(v.at("orderId").as_string()))] = std::string(v.at("filledQuantity").as_string());
            }
            snapshotAsOf = o.at("asOf").at("eventSeq").as_int64();
            lastSeq = std::max(lastSeq, snapshotAsOf);
            snapshots++;
            seenOrderSeqs.clear();
        }
        else if ("snapshot" == type)
        {
            balances.clear();
            for (const json::value &v : o.at("assets").as_array())
            {
                balances[std::string(v.at("assetId").as_string())] = std::string(v.at("available").as_string());
            }
            balanceSnapshots++;
        }
        else if ("order" == type)
        {
            const std::int64_t s = o.at("eventSeq").as_int64();
            if ((snapshots > 0 && s <= snapshotAsOf) || !seenOrderSeqs.insert(s).second)
            {
                duplicates.push_back(s);
            }
            lastSeq = std::max(lastSeq, s);
            const json::object &ord = o.at("order").as_object();
            const std::int64_t id = std::stoll(std::string(ord.at("orderId").as_string()));
            const std::string status(ord.at("status").as_string());
            if ("FILLED" == status || "CANCELLED" == status || "REJECTED" == status || "EXPIRED" == status)
            {
                orders.erase(id);
            }
            else
            {
                orders[id] = std::string(ord.at("filledQuantity").as_string());
            }
            orderFrames++;
        }
        else if ("fill" == type)
        {
            lastSeq = std::max(lastSeq, o.at("eventSeq").as_int64());
            const std::int64_t trade = std::stoll(std::string(o.at("fill").at("tradeId").as_string()));
            if (!fills.insert(trade).second)
            {
                duplicateFills.push_back(trade);
            }
        }
        else if ("balance" == type)
        {
            balances[std::string(o.at("assetId").as_string())] = std::string(o.at("available").as_string());
        }
        else if ("heartbeat" == type || "pong" == type)
        {
            if (o.at("eventSeq").is_int64())
            {
                lastSeq = std::max(lastSeq, o.at("eventSeq").as_int64());
            }
        }
        else if ("resync" == type)
        {
            resyncs.push_back(std::string(o.at("reason").as_string()));
        }
    }

    // the open orders and their filled quantities equal the core's
    bool matches(const FakeCore &core, std::int64_t userId, std::string &why) const
    {
        std::map<std::int64_t, std::string> expect;
        for (const auto &[id, e] : core.open)
        {
            if (e.userId == userId)
            {
                expect[id] = openexchange::gateway::rest::formatMoney(e.filledQty);
            }
        }
        if (expect == orders)
        {
            return true;
        }
        why = "core has " + std::to_string(expect.size()) + " open, client " + std::to_string(orders.size());
        for (const auto &[id, f] : expect)
        {
            const auto it = orders.find(id);
            if (it == orders.end())
            {
                why += "; missing " + std::to_string(id);
            }
            else if (it->second != f)
            {
                why += "; order " + std::to_string(id) + " filled " + it->second + " expected " + f;
            }
        }
        for (const auto &[id, f] : orders)
        {
            if (0 == expect.count(id))
            {
                why += "; extra " + std::to_string(id);
            }
        }
        return false;
    }

    std::size_t count(const std::string &type) const
    {
        std::size_t n = 0;
        for (const std::string &t : types)
        {
            n += t == type ? 1 : 0;
        }
        return n;
    }

    std::shared_ptr<FakeOutlet> out;
    std::size_t cursor = 0;
    std::vector<std::string> types;
    std::map<std::int64_t, std::string> orders; // orderId -> filledQuantity
    std::set<std::int64_t> fills;
    std::map<std::string, std::string> balances; // assetId -> available
    std::vector<std::string> resyncs;
    std::vector<std::int64_t> duplicates;
    std::vector<std::int64_t> duplicateFills;
    std::set<std::int64_t> seenOrderSeqs;
    std::int64_t snapshotAsOf = -1;
    std::int64_t lastSeq = -1;
    int snapshots = 0;
    int balanceSnapshots = 0;
    int orderFrames = 0;
};

inline st::StreamCoreSettings settings()
{
    st::StreamCoreSettings s;
    s.headProbeMs = 1'000'000; // only the first probe unless a test says otherwise
    s.heartbeatMs = 1'000'000;
    s.userLingerMs = 30'000;
    return s;
}

class Rig
{
public:
    explicit Rig(st::StreamCoreSettings s = settings()) :
        core(s, fake, [this] { return config; }, nullptr, &streamStats)
    {
        auto c = std::make_shared<gs::CoreConfig>();
        wire::AssetConfig usd;
        usd.assetId = 0;
        usd.code = { 'U', 'S', 'D' };
        wire::AssetConfig btc;
        btc.assetId = 1;
        btc.code = { 'B', 'T', 'C' };
        c->assets = { usd, btc };
        config = c;
    }

    // registration and the first head probe: the watermark is the core's head
    void start()
    {
        core.onRegistered(1, 1, now);
        step(3);
    }

    // one duty cycle: the core answers what was asked (unless holding), the egress arrives, the clients read
    void step(int n = 1)
    {
        for (int i = 0; i < n; ++i)
        {
            now += MS;
            core.doWork(now);
            if (autoAnswer)
            {
                fake.answerAll();
            }
            fake.deliver(core, now);
            core.doWork(now);
            for (Client &c : clients)
            {
                c.take();
            }
        }
    }

    std::size_t connect(std::int64_t userId, unsigned channels, std::optional<std::int64_t> resume = std::nullopt)
    {
        auto out = std::make_shared<FakeOutlet>();
        const std::uint64_t id = ++nextConn;
        core.open(id, userId, out, now);
        core.subscribe(id, channels, resume, now);
        clients.emplace_back(out);
        connIds.push_back(id);
        return clients.size() - 1;
    }

    // a signed-out connection (engine status only)
    std::size_t connectAnonymous()
    {
        auto out = std::make_shared<FakeOutlet>();
        const std::uint64_t id = ++nextConn;
        core.openAnonymous(id, out, now);
        clients.emplace_back(out);
        connIds.push_back(id);
        return clients.size() - 1;
    }

    void disconnect(std::size_t client)
    {
        clients[client].out->isClosed = true;
        core.gone(connIds[client], now);
    }

    FakeCore fake;
    std::shared_ptr<const gs::CoreConfig> config;
    st::StreamStats streamStats; // before core: the core writes its counters here
    st::StreamCore core;
    const st::StreamStats &stats() const { return streamStats; }
    std::deque<Client> clients;
    std::vector<std::uint64_t> connIds;
    std::uint64_t nextConn = 0;
    std::int64_t now = 1'000'000'000;
    bool autoAnswer = true;
};

}}

#endif
