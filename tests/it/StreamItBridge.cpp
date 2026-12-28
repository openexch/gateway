// gw_stream_it_bridge - test-only (never installed): stands in for the matching side of the core in the T1 rows (the
// matching engine, its forwarder and its settlement bridge), so that a real core opens and orders fill with no matching
// engine. It holds the two sessions the core wants before it takes an order, for as long as the process lives: the core
// closes its gate (NO_MATCHING) 5 s after the last FORWARDER or the last BRIDGE session went. One process per cluster.
//
// The BRIDGE session sends MeJournalTrade (61) frames from stdin; the core settles the trade against the two orders'
// holds and emits ACK_NEW and FILL events for both orders. Under core behaviour 5 the feed is admitted only once bound:
// `bind` sends the ME's FRESH MeEngineConfig (68, journalSeq 1, meEpoch = the core's genesisId), which binds the epoch
// and activates the ME lane (an ADMIN gate OPEN is refused before it); each trade then carries that epoch and journalSeq
// tradeId + 1.
//
// The FORWARDER session answers the start check. A core whose leader started from its own disk takes no order until the
// matching side has named the head of its journal (StartCheckState 120 -> StartCheckReport 83, part MATCH). The journal
// this process stands for is what it sent itself, so the head it reports is the highest journalSeq it offered; the
// report goes out again every second until the core says that the part has passed, as the forwarder does it. It relays no
// MeDispatch: nothing matches here. The part MONEY needs no answer: the members of these rows write no money journal.
// The part OPERATOR is a person's: `pass` stands in for him. A third session, with an ADMIN key, sends StartCheckPass (84)
// for the newest check once no other part is open, and lives only that long.
// An offer is not an append: a frame offered to a leader that dies before the log holds it is lost, and the core takes
// the next one as a gap (BRIDGE_HALT: the global gate suspended). So, as the ME's bridge resends from the core's cursor,
// this one offers again, at each new session or leadership term, every frame it offered in the previous one, ahead of
// any new frame; the core takes a copy of an applied frame as a duplicate.
//
// usage: gw_stream_it_bridge --mode embedded|external --dir <driver parent dir | AERON_DIR> --ingress <id=host:port,...>
//            --host <response host> [--instance N]
//        credentials: CORE_AUTH_CREDENTIAL (a BRIDGE key), GW_IT_FORWARDER_CREDENTIAL (a FORWARDER key),
//                     GW_IT_OPERATOR_CREDENTIAL (an ADMIN key, read by `pass`)
// stdin:  bind <genesisId>
//         | trade <tradeId> <market> <takerOrderId> <takerUser> <makerOrderId> <makerUser> <price> <qty> <takerIsBuy 0|1>
//         | pass | status | quit
// stdout: "REGISTERED" (both sessions), "SENT bind", "SENT <tradeId>", "RESENT bind|<tradeId>" (offered again after a
//         session or term change), "HEAD <term> <journalSeq>" (a start check answered; once per check),
//         "OPERATOR <term>" (only the operator's part of a start check is open; once per check), "PASSED <term>" (the check
//         closed after `pass`), "STATUS registered=<0|1>", "ERROR ..."
#include <poll.h>
#include <unistd.h>

#include <algorithm>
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
#include "com_openexchange_core_infrastructure_generated/StartCheckPass.h"
#include "com_openexchange_core_infrastructure_generated/StartCheckReport.h"
#include "com_openexchange_core_infrastructure_generated/StartCheckState.h"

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

// The start check the core has open: the answer to its part MATCH, and the operator's pass.
class StartCheckAnswer
{
public:
    void onEgress(const cl::EgressMessage &m)
    {
        char *buffer = reinterpret_cast<char *>(const_cast<std::uint8_t *>(m.payload));
        money::MessageHeader header(buffer, 0, m.length, 0);
        if (header.schemaId() != money::MessageHeader::sbeSchemaId() ||
            header.templateId() != money::StartCheckState::sbeTemplateId())
        {
            return;
        }
        money::StartCheckState state(buffer, money::MessageHeader::encodedLength(), m.length, header.blockLength(),
            header.version());
        const bool match = state.openParts().match();
        const bool onlyOperator = state.openParts().operatorPass() && !match && !state.openParts().money();
        m_open = false;
        m_operator = false;
        m_checks = false;
        auto &checks = state.checks();
        while (checks.hasNext()) // the newest last
        {
            checks.next();
            m_open = match;
            m_operator = onlyOperator;
            m_checks = true;
            if (checks.term() != m_term || checks.checkTimeUs() != m_checkTimeUs)
            {
                m_term = checks.term();
                m_checkTimeUs = checks.checkTimeUs();
                m_dueAt = {};
                m_told = false;
                m_operatorTold = false;
            }
        }
    }

    // Offers the report when one is due. True when the core got it for the first time.
    template<typename Client>
    bool doWork(Client &client, std::int64_t head)
    {
        const auto now = std::chrono::steady_clock::now();
        if (!m_open || now < m_dueAt)
        {
            return false;
        }
        std::vector<std::uint8_t> b(256, 0);
        money::StartCheckReport r;
        r.wrapAndApplyHeader(reinterpret_cast<char *>(b.data()), 0, b.size())
            .correlationId(++m_correlationId)
            .part(money::StartCheckPart::MATCH);
        r.checksCount(1).next().term(m_term).checkTimeUs(m_checkTimeUs).value(head);
        if (cl::OfferStatus::OK !=
            client.tryOffer(b.data(), money::MessageHeader::encodedLength() + r.encodedLength()).status)
        {
            return false;
        }
        m_dueAt = now + std::chrono::seconds(1);
        return !std::exchange(m_told, true);
    }

    // Sends the operator's pass of the newest check, again every second while only his part is open.
    template<typename Client>
    void pass(Client &client)
    {
        const auto now = std::chrono::steady_clock::now();
        if (!m_operator || now < m_passDueAt)
        {
            return;
        }
        std::vector<std::uint8_t> b(256, 0);
        money::StartCheckPass p;
        p.wrapAndApplyHeader(reinterpret_cast<char *>(b.data()), 0, b.size())
            .correlationId(++m_correlationId)
            .term(m_term)
            .checkTimeUs(m_checkTimeUs)
            .part(money::StartCheckPart::OPERATOR)
            .neverReadHead(0);
        if (cl::OfferStatus::OK ==
            client.tryOffer(b.data(), money::MessageHeader::encodedLength() + p.encodedLength()).status)
        {
            m_passDueAt = now + std::chrono::seconds(1);
        }
    }

    // True once per check, when only the operator's part is open.
    bool operatorsTurn() { return m_operator && !std::exchange(m_operatorTold, true); }
    bool checkOpen() const { return m_checks; }
    std::int64_t term() const { return m_term; }

private:
    bool m_open = false;
    bool m_operator = false;     // only the operator's part is open
    bool m_operatorTold = false;
    bool m_checks = false;       // any check is open
    bool m_told = false;
    std::int64_t m_term = 0;
    std::int64_t m_checkTimeUs = 0;
    std::int64_t m_correlationId = 0;
    std::chrono::steady_clock::time_point m_dueAt{};
    std::chrono::steady_clock::time_point m_passDueAt{};
};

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
    const cl::CredentialsResult forwarderCredentials =
        cl::credentialsFromEnvironment(cl::SessionClass::FORWARDER, "GW_IT_FORWARDER_CREDENTIAL");
    if (!forwarderCredentials.ok())
    {
        std::fprintf(stderr, "gw_stream_it_bridge: %s\n", forwarderCredentials.error.c_str());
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
    cl::ClientSettings forwarderSettings = clientSettings;
    forwarderSettings.credentials = forwarderCredentials.credentials.encode();
    forwarderSettings.clientName = "gw_stream_it_forwarder";
    cl::RegistrarSettings frs = rs;
    frs.sessionClass = cl::SessionClass::FORWARDER;
    frs.credentialClass = forwarderCredentials.credentials.sessionClass;
    frs.channels = cl::core_channel::CONTROL;
    {
        at::AeronTransport transport(aeron);
        AeronClient client(transport, clientSettings);
        cl::CoreSessionRegistrar<AeronClient> registrar(client, rs);
        at::AeronTransport forwarderTransport(aeron);
        AeronClient forwarder(forwarderTransport, forwarderSettings);
        cl::CoreSessionRegistrar<AeronClient> forwarderRegistrar(forwarder, frs);
        StartCheckAnswer startCheck;
        at::AeronTransport operatorTransport(aeron);
        std::unique_ptr<AeronClient> operatorClient; // from `pass` until the check closed
        for (AeronClient *c : { &client, &forwarder })
        {
            if (!c->connect())
            {
                std::fprintf(stderr, "gw_stream_it_bridge: connect refused: %s\n", c->lastDetail().c_str());
                return 78;
            }
        }
        struct Frame
        {
            std::vector<std::uint8_t> bytes;
            std::string id;
            std::int64_t journalSeq = 0;
            bool resend = false;
        };
        std::deque<Frame> queue;
        std::vector<Frame> offeredThisEra;  // offered in the current session and term: offered again in the next one
        std::pair<std::uint64_t, std::int64_t> era{ 0, 0 };
        bool haveEra = false;
        std::int64_t head = 0;     // the highest journalSeq offered: the head of the journal this process stands for
        std::int64_t meEpoch = 0;  // the bound epoch (bind), 0 before: a trade is refused here, never sent unbound
        bool announced = false;
        std::string pendingLine;
        bool quit = false;
        while (!quit)
        {
            for (AeronClient *c : { &client, &forwarder })
            {
                const cl::ClientState s = c->state();
                if (cl::ClientState::CLOSED == s || cl::ClientState::FAILED == s)
                {
                    c->connect();
                }
                c->doWork();
            }
            registrar.doWork();
            forwarderRegistrar.doWork();
            client.poll([&](const cl::EgressMessage &m) { registrar.onEgress(m); }, 32);
            forwarder.poll([&](const cl::EgressMessage &m) {
                if (!forwarderRegistrar.onEgress(m))
                {
                    startCheck.onEgress(m);
                }
            }, 32);
            const bool registered = registrar.isRegistered() && forwarderRegistrar.isRegistered();
            if (registered && !announced)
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
                head = std::max(head, queue.front().journalSeq);
                offeredThisEra.push_back(std::move(queue.front()));
                queue.pop_front();
            }
            // the head is known only once every frame of an earlier session or term is offered again
            if (forwarderRegistrar.isRegistered() && queue.empty() && startCheck.doWork(forwarder, head))
            {
                out("HEAD " + std::to_string(startCheck.term()) + " " + std::to_string(head));
            }
            if (startCheck.operatorsTurn())
            {
                out("OPERATOR " + std::to_string(startCheck.term()));
            }
            if (operatorClient)
            {
                const cl::ClientState s = operatorClient->state();
                if (cl::ClientState::CLOSED == s || cl::ClientState::FAILED == s)
                {
                    operatorClient->connect();
                }
                operatorClient->doWork();
                operatorClient->poll([](const cl::EgressMessage &) {}, 32); // the FORWARDER session shows the outcome
                if (startCheck.checkOpen())
                {
                    startCheck.pass(*operatorClient);
                }
                else
                {
                    operatorClient->close();
                    operatorClient.reset();
                    out("PASSED " + std::to_string(startCheck.term()));
                }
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
                        out(std::string("STATUS registered=") + (registered ? "1" : "0"));
                    }
                    else if ("pass" == verb && !startCheck.checkOpen())
                    {
                        out("ERROR pass: no start check is open");
                    }
                    else if ("pass" == verb)
                    {
                        const cl::CredentialsResult key =
                            cl::credentialsFromEnvironment(cl::SessionClass::ADMIN, "GW_IT_OPERATOR_CREDENTIAL");
                        if (!key.ok())
                        {
                            out("ERROR pass: " + key.error);
                            continue;
                        }
                        cl::ClientSettings operatorSettings = clientSettings;
                        operatorSettings.credentials = key.credentials.encode();
                        operatorSettings.clientName = "gw_stream_it_operator";
                        operatorClient = std::make_unique<AeronClient>(operatorTransport, operatorSettings);
                        operatorClient->connect();
                    }
                    else if ("bind" == verb && (!(in >> meEpoch) || meEpoch <= 0))
                    {
                        meEpoch = 0;
                        out("ERROR bind needs a genesisId above 0");
                    }
                    else if ("bind" == verb)
                    {
                        // the ME's genesis record as the ME journals it: config 1, ME behaviour 2 and wire ceiling 15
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
                            .maxWireVersion(15)
                            .decision(money::ConfigDecision::FRESH);
                        b.resize(money::MessageHeader::encodedLength() + c.encodedLength());
                        queue.push_back(Frame{ std::move(b), "bind", 1 });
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
                        // the ME's own clock (epoch microseconds, money schema 15), as the matching engine stamps a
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
                        queue.push_back(Frame{ std::move(b), std::to_string(tradeId), tradeId + 1 });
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
        forwarder.close();
    }
    monitor->beginDeliberateClose(); // the owner's close from here on, not a fatal one (as gw_session_it)
    aeron.reset();
    if (driver)
    {
        driver->close(5000);
    }
    return 0;
}
