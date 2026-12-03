// gw_stream_it_bridge - test-only (never installed): stands in for the matching engine's settlement bridge in the
// stream's T1 rows, so that orders fill against a real core with no matching engine. One BRIDGE session registers and
// sends MeJournalTrade (61) frames from stdin; the core settles the trade against the two orders' holds and emits
// ACK_NEW and FILL events for both orders. Under core behaviour 4 the feed is admitted only once bound: `bind` sends the
// ME's FRESH MeEngineConfig (68, journalSeq 1, meEpoch = the core's genesisId), which binds the epoch and activates the
// ME lane (an ADMIN gate OPEN is refused before it); each trade then carries that epoch and journalSeq tradeId + 1.
// An offer is not an append: a frame offered to a leader that dies before the log holds it is lost, and the core takes
// the next one as a gap (BRIDGE_HALT: the global gate suspended). So, as the ME's bridge resends from the core's cursor,
// this one offers again, at each new session or leadership term, every frame it offered in the previous one, ahead of
// any new frame; the core takes a copy of an applied frame as a duplicate.
//
// usage: gw_stream_it_bridge --mode embedded|external --dir <driver parent dir | AERON_DIR> --ingress <id=host:port,...>
//            --host <response host> [--instance N]
//        credential: CORE_AUTH_CREDENTIAL (a BRIDGE key)
// stdin:  bind <genesisId>
//         | trade <tradeId> <market> <takerOrderId> <takerUser> <makerOrderId> <makerUser> <price> <qty> <takerIsBuy 0|1>
//         | status | quit
// stdout: "REGISTERED", "SENT bind", "SENT <tradeId>", "RESENT bind|<tradeId>" (offered again after a session or term
//         change), "STATUS registered=<0|1>", "ERROR ..."
#include <poll.h>
#include <unistd.h>

#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <deque>
#include <memory>
#include <sstream>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "cluster_tools/client/ClusterClient.h"
#include "cluster_tools/client/CoreSessionRegistrar.h"
#include "cluster_tools/client/Credentials.h"
#include "cluster_tools/client/aeron/AeronTransport.h"
#include "cluster_tools/client/aeron/FatalErrors.h"
#include "cluster_tools/runtime/EmbeddedDriver.h"

#include "com_openexchange_core_infrastructure_generated/BoolFlag.h"
#include "com_openexchange_core_infrastructure_generated/ConfigDecision.h"
#include "com_openexchange_core_infrastructure_generated/MeEngineConfig.h"
#include "com_openexchange_core_infrastructure_generated/MeJournalTrade.h"
#include "com_openexchange_core_infrastructure_generated/MessageHeader.h"

namespace cl = cluster_tools::client;
namespace at = cluster_tools::client::aeron_transport;
namespace rt = cluster_tools::runtime;
namespace money = com::openexchange::core::infrastructure::generated;

namespace {

using AeronClient = cl::ClusterClient<at::AeronTransport>;

void out(const std::string &line)
{
    std::fputs(line.c_str(), stdout);
    std::fputc('\n', stdout);
    std::fflush(stdout);
}

std::string arg(const std::vector<std::string> &args, const std::string &name, const std::string &fallback = "")
{
    for (std::size_t i = 0; i + 1 < args.size(); ++i)
    {
        if (args[i] == name)
        {
            return args[i + 1];
        }
    }
    if (fallback.empty())
    {
        std::fprintf(stderr, "gw_stream_it_bridge: %s is required\n", name.c_str());
        std::exit(64);
    }
    return fallback;
}

}

int main(int argc, char **argv)
{
    const std::vector<std::string> args(argv + 1, argv + argc);
    const std::string mode = arg(args, "--mode");
    const std::string dir = arg(args, "--dir");
    const std::int64_t instance = std::stoll(arg(args, "--instance", "71"));
    const cl::CredentialsResult credentials = cl::credentialsFromEnvironment(cl::SessionClass::BRIDGE);
    if (!credentials.ok())
    {
        std::fprintf(stderr, "gw_stream_it_bridge: %s\n", credentials.error.c_str());
        return 78;
    }
    std::unique_ptr<rt::EmbeddedDriver> driver;
    std::string aeronDir = dir;
    if ("embedded" == mode)
    {
        rt::EmbeddedDriverOptions options;
        options.processName = "gw_stream_it_bridge";
        options.dirPrefix = "gw-stream-it-bridge-";
        options.instanceKey = "--instance";
        aeronDir = rt::EmbeddedDriver::dirFor(dir, instance, options);
        driver = std::make_unique<rt::EmbeddedDriver>(options, [](const std::string &why) {
            std::fprintf(stderr, "gw_stream_it_bridge: embedded driver terminated: %s\n", why.c_str());
            std::_Exit(70);
        });
        std::string error;
        if (!driver->start(aeronDir, false, error))
        {
            std::fprintf(stderr, "gw_stream_it_bridge: embedded driver: %s\n", error.c_str());
            return 70;
        }
    }
    auto monitor = std::make_shared<at::AeronFatalMonitor>();
    std::shared_ptr<aeron::Aeron> aeron;
    try
    {
        at::AeronClientOptions options;
        options.aeronDir = aeronDir;
        options.clientName = "gw_stream_it_bridge";
        options.driverTimeoutMs = 10'000;
        aeron = at::connectAeron(options, monitor);
    }
    catch (const std::exception &e)
    {
        std::fprintf(stderr, "gw_stream_it_bridge: no media driver at %s: %s\n", aeronDir.c_str(), e.what());
        return 70;
    }
    cl::ClientSettings clientSettings;
    clientSettings.ingressEndpoints = arg(args, "--ingress");
    clientSettings.ingressChannel = "aeron:udp?term-length=4m|mtu=8192";
    clientSettings.responseChannel = "aeron:udp?endpoint=" + arg(args, "--host") + ":0|term-length=4m|mtu=8192";
    clientSettings.credentials = credentials.credentials.encode();
    clientSettings.clientName = "gw_stream_it_bridge";
    cl::RegistrarSettings rs;
    rs.sessionClass = cl::SessionClass::BRIDGE;
    rs.credentialClass = credentials.credentials.sessionClass;
    rs.channels = cl::core_channel::ACKS;
    rs.identity = instance;
    rs.resendIntervalNs = 2'000'000'000LL;
    {
        at::AeronTransport transport(aeron);
        AeronClient client(transport, clientSettings);
        cl::CoreSessionRegistrar<AeronClient> registrar(client, rs);
        if (!client.connect())
        {
            std::fprintf(stderr, "gw_stream_it_bridge: connect refused: %s\n", client.lastDetail().c_str());
            return 78;
        }
        struct Frame
        {
            std::vector<std::uint8_t> bytes;
            std::string id;
            bool resend = false;
        };
        std::deque<Frame> queue;
        std::vector<Frame> offeredThisEra;  // offered in the current session and term: offered again in the next one
        std::pair<std::uint64_t, std::int64_t> era{ 0, 0 };
        bool haveEra = false;
        std::int64_t meEpoch = 0;  // the bound epoch (bind), 0 before: a trade is refused here, never sent unbound
        bool announced = false;
        std::string pendingLine;
        bool quit = false;
        while (!quit)
        {
            const cl::ClientState s = client.state();
            if (cl::ClientState::CLOSED == s || cl::ClientState::FAILED == s)
            {
                client.connect();
            }
            client.doWork();
            registrar.doWork();
            client.poll([&](const cl::EgressMessage &m) { registrar.onEgress(m); }, 32);
            if (registrar.isRegistered() && !announced)
            {
                announced = true;
                out("REGISTERED");
            }
            if (registrar.isRegistered())
            {
                const std::pair<std::uint64_t, std::int64_t> now{ client.sessionEpoch(), client.leadershipTermId() };
                if (haveEra && now != era)
                {
                    for (auto it = offeredThisEra.rbegin(); it != offeredThisEra.rend(); ++it)
                    {
                        it->resend = true;
                        queue.push_front(std::move(*it));
                    }
                    offeredThisEra.clear();
                }
                era = now;
                haveEra = true;
            }
            while (registrar.isRegistered() && !queue.empty())
            {
                const cl::OfferResult r = client.tryOffer(queue.front().bytes.data(), queue.front().bytes.size());
                if (cl::OfferStatus::OK != r.status)
                {
                    break;
                }
                out((queue.front().resend ? "RESENT " : "SENT ") + queue.front().id);
                offeredThisEra.push_back(std::move(queue.front()));
                queue.pop_front();
            }
            pollfd p{ 0, POLLIN, 0 };
            if (::poll(&p, 1, 0) > 0)
            {
                char buf[4096];
                const ssize_t n = ::read(0, buf, sizeof(buf));
                if (n <= 0)
                {
                    break;
                }
                pendingLine.append(buf, static_cast<std::size_t>(n));
                std::size_t nl;
                while (std::string::npos != (nl = pendingLine.find('\n')))
                {
                    const std::string line = pendingLine.substr(0, nl);
                    pendingLine.erase(0, nl + 1);
                    std::istringstream in(line);
                    std::string verb;
                    in >> verb;
                    if ("quit" == verb)
                    {
                        quit = true;
                    }
                    else if ("status" == verb)
                    {
                        out(std::string("STATUS registered=") + (registrar.isRegistered() ? "1" : "0"));
                    }
                    else if ("bind" == verb && (!(in >> meEpoch) || meEpoch <= 0))
                    {
                        meEpoch = 0;
                        out("ERROR bind needs a genesisId above 0");
                    }
                    else if ("bind" == verb)
                    {
                        // the ME's genesis record as the ME journals it: config 1, ME behaviour 2 and wire ceiling 13
                        // (the release genesis of the matching engine; the core records it, it does not gate on it), a
                        // ledger capacity above any run's orders; FRESH at journalSeq 1 under meEpoch = genesisId
                        std::vector<std::uint8_t> b(256, 0);
                        money::MeEngineConfig c;
                        c.wrapAndApplyHeader(reinterpret_cast<char *>(b.data()), 0, b.size())
                            .egressSeq(1)
                            .journalSeq(1)
                            .meEpoch(meEpoch)
                            .configVersion(1)
                            .behaviorVersion(2)
                            .ledgerCapacity(1'000'000)
                            .maxWireVersion(13)
                            .decision(money::ConfigDecision::FRESH);
                        b.resize(money::MessageHeader::encodedLength() + c.encodedLength());
                        queue.push_back(Frame{ std::move(b), "bind" });
                    }
                    else if ("trade" == verb && 0 == meEpoch)
                    {
                        out("ERROR trade before bind");
                    }
                    else if ("trade" == verb)
                    {
                        std::int64_t tradeId, takerOrder, takerUser, makerOrder, makerUser, price, qty;
                        int market, buy;
                        in >> tradeId >> market >> takerOrder >> takerUser >> makerOrder >> makerUser >> price >> qty >> buy;
                        std::vector<std::uint8_t> b(256, 0);
                        // the ME's own clock (epoch microseconds, money schema 12), as the matching engine stamps a
                        // trade; never 0
                        const std::int64_t meNowUs = std::chrono::duration_cast<std::chrono::microseconds>(
                            std::chrono::system_clock::now().time_since_epoch()).count();
                        money::MeJournalTrade t;
                        t.wrapAndApplyHeader(reinterpret_cast<char *>(b.data()), 0, b.size())
                            .egressSeq(tradeId + 1)
                            .tradeId(tradeId)
                            .marketId(market)
                            .takerOrderId(1'000'000 + takerOrder)
                            .takerUserId(takerUser)
                            .makerOrderId(1'000'000 + makerOrder)
                            .makerUserId(makerUser)
                            .price(price)
                            .quantity(qty)
                            .takerIsBuy(buy ? money::BoolFlag::TRUE : money::BoolFlag::FALSE)
                            .meTimestampUs(meNowUs)
                            .takerOmsOrderId(takerOrder)
                            .makerOmsOrderId(makerOrder)
                            .meEpoch(meEpoch)
                            .journalSeq(tradeId + 1);
                        b.resize(money::MessageHeader::encodedLength() + t.encodedLength());
                        queue.push_back(Frame{ std::move(b), std::to_string(tradeId) });
                    }
                    else if (!verb.empty())
                    {
                        out("ERROR unknown verb " + verb);
                    }
                }
            }
            std::this_thread::sleep_for(std::chrono::microseconds(200));
        }
        client.close();
    }
    monitor->beginDeliberateClose(); // the owner's close from here on, not a fatal one (as gw_session_it)
    aeron.reset();
    if (driver)
    {
        driver->close(5000);
    }
    return 0;
}
