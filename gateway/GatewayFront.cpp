#include "GatewayFront.h"

#include "gateway/common/FrontLog.h"

namespace openexchange { namespace gateway {

GatewayFront::GatewayFront(const GatewaySettings &g, AuthMaterial material, DutyBridge &bridge) :
    m_settings(g), m_bridge(bridge)
{
    const CommonSettings &c = g.common;
    for (const std::string &w : g.warnings)
    {
        frontLog(FrontLevel::WARN, "%s", w.c_str());
    }
    const bool demo = 0 != (c.authModes & auth_mode::DEMO);
    if (demo)
    {
        PgSettings pg;
        pg.url = *c.pgUrl;
        pg.workers = static_cast<int>(g.pgAuthPool);
        pg.statementTimeoutMs = g.pgStatementTimeoutMs;
        pg.migrate = true;
        pg.retryMs = g.pgRetryMs;
        pg.schemaTimeoutMs = g.pgSchemaTimeoutMs;
        m_store = std::make_unique<PgUserStore>(pg);
        m_storePool = std::make_unique<WorkPool>("gw-pg-auth", static_cast<int>(g.pgAuthPool),
            static_cast<std::size_t>(g.pgQueue));
        m_hashPool = std::make_unique<WorkPool>("gw-hash", static_cast<int>(g.hashThreads),
            static_cast<std::size_t>(g.hashQueue));
        if (g.userRecordDir)
        {
            UserRecorderSettings rs;
            rs.pg = pg;
            rs.dir = *g.userRecordDir;
            std::string why;
            rs.seal = RecordSeal::parse(*g.userRecordCertificate, why); // checked with the settings
            m_record = std::make_unique<UserRecorder>(std::move(rs), [this] { return m_store->schemaReady(); }, [this] {
                const auto config = m_bridge.config();
                return config && config->reported ? config->head.genesisId : std::int64_t{ 0 };
            });
        }
    }
    if (c.pgUrl)
    {
        // history reads: their own connections and queue, so a history storm never takes one of the auth pool's
        PgHistorySettings hs;
        hs.url = *c.pgUrl;
        hs.workers = static_cast<int>(g.pgHistoryPool);
        hs.statementTimeoutMs = g.pgStatementTimeoutMs;
        hs.retryMs = g.pgRetryMs;
        m_history = std::make_unique<PgHistoryStore>(hs);
        m_historyPool = std::make_unique<WorkPool>("gw-pg-hist", static_cast<int>(g.pgHistoryPool),
            static_cast<std::size_t>(g.pgQueue));
    }
    else
    {
        frontLog(FrontLevel::INFO, "history reads off: GATEWAY_PG_URL is unset (history routes answer 503 "
            "HISTORY_UNAVAILABLE)");
    }
    if (g.moneyPgUrl)
    {
        // balance movements: the core money database, read-only, on connections and a queue of their own. Never
        // GATEWAY_PG_URL in its place: without this URL the route answers 503 MOVEMENTS_UNAVAILABLE
        PgHistorySettings ms;
        ms.url = *g.moneyPgUrl;
        ms.workers = static_cast<int>(g.pgMoneyPool);
        ms.statementTimeoutMs = g.pgStatementTimeoutMs;
        ms.retryMs = g.pgRetryMs;
        ms.label = "money";
        m_money = std::make_unique<PgHistoryStore>(ms);
        m_moneyPool = std::make_unique<WorkPool>("gw-pg-money", static_cast<int>(g.pgMoneyPool),
            static_cast<std::size_t>(g.pgQueue));
    }
    else
    {
        frontLog(FrontLevel::INFO, "balance movements off: GATEWAY_MONEY_PG_URL is unset (GET /api/v2/balances/movements "
            "answers 503 MOVEMENTS_UNAVAILABLE)");
    }
    AuthenticatorSettings as;
    as.modes = c.authModes;
    as.tokenCacheTtlMs = c.tokenCacheTtlMs;
    as.tokenStaleMs = c.tokenStaleMs;
    as.unknownLookupInflight = g.tokenLookupInflight;
    m_auth = std::make_unique<Authenticator>(as, std::move(material), m_store.get(), m_storePool.get());
    ApiDeps deps;
    deps.settings = &g;
    deps.auth = m_auth.get();
    deps.store = m_store.get();
    deps.storePool = m_storePool.get();
    deps.hashPool = m_hashPool.get();
    deps.record = m_record.get();
    deps.history = m_history.get();
    deps.historyPool = m_historyPool.get();
    deps.money = m_money.get();
    deps.moneyPool = m_moneyPool.get();
    deps.askCore = [this](session::Command command, std::function<void(const session::Outcome &)> done) {
        return m_bridge.submit(std::move(command), std::move(done));
    };
    if (g.allowTreasuryLane && g.treasuryCredentials)
    {
        // Deposit and Withdraw reach the duty thread through the same ring; it hands them to the TREASURY session
        deps.askTreasury = [this](session::Command command, std::function<void(const session::Outcome &)> done) {
            return m_bridge.submit(std::move(command), std::move(done));
        };
    }
    deps.config = [this] { return m_bridge.config(); };
    deps.registered = [this] { return m_bridge.registered(); };
    m_api = std::make_unique<GatewayApi>(std::move(deps));
    HttpServerSettings hs;
    hs.host = c.publicBind.host;
    hs.port = c.publicBind.port;
    hs.ioThreads = static_cast<int>(c.ioThreads);
    hs.maxBodyBytes = static_cast<std::size_t>(g.maxBodyBytes);
    hs.maxHeaderBytes = static_cast<std::size_t>(g.maxHeaderBytes);
    hs.idleTimeoutMs = g.httpIdleTimeoutMs;
    hs.maxConnections = c.maxConnections;
    hs.threadPrefix = "gw";
    m_server = std::make_unique<HttpServer>(hs, [this](std::shared_ptr<HttpExchange> ex) {
        if (EDGE_READY_PATH == ex->path() && m_edgeView)
        {
            // the load balancer's health check of this backend (Admin.h edgeRoute); never under /api/v2; counted and
            // under its per-source budget like every other request
            m_api->edgeReady(std::move(ex), m_edgeView());
            return;
        }
        m_api->handle(std::move(ex));
    });
}

GatewayFront::~GatewayFront()
{
    stop(m_settings.common.stopTimeoutMs);
}

bool GatewayFront::bind(std::string &error)
{
    return m_server->bind(error);
}

void GatewayFront::start()
{
    if (m_hashPool)
    {
        m_hashPool->start();
    }
    if (m_storePool)
    {
        m_store->startSchema(); // in the background: neither the start nor the core session waits for the database
        m_storePool->start();
    }
    if (m_record)
    {
        m_record->start();
    }
    if (m_historyPool)
    {
        m_historyPool->start();
    }
    if (m_moneyPool)
    {
        m_moneyPool->start();
    }
    m_bridge.startCompletions();
    m_api->startHistoryProbe();
    m_server->start();
}

bool GatewayFront::stop(std::int64_t boundMs)
{
    bool ok = m_server->stop(boundMs);
    m_api->stopHistoryProbe();
    m_api->stopFunding();
    if (m_hashPool)
    {
        ok = m_hashPool->stop(boundMs) && ok;
    }
    if (m_record)
    {
        ok = m_record->stop(boundMs) && ok;
    }
    if (m_storePool)
    {
        ok = m_store->stopSchema(boundMs) && ok;
        ok = m_storePool->stop(boundMs) && ok;
    }
    if (m_historyPool)
    {
        ok = m_historyPool->stop(boundMs) && ok;
    }
    if (m_moneyPool)
    {
        ok = m_moneyPool->stop(boundMs) && ok;
    }
    ok = m_bridge.stopCompletions(boundMs) && ok;
    return ok;
}

std::string GatewayFront::healthJson() const
{
    return ",\"http\":{\"accepting\":" + std::string(m_server->accepting() ? "true" : "false") + ",\"connections\":" +
        std::to_string(m_server->connections()) + ",\"refusedConnections\":" +
        std::to_string(m_server->refusedConnections()) + ",\"commandRing\":" + std::to_string(m_bridge.commandsQueued()) +
        "}" + m_api->healthJson();
}

std::string GatewayFront::metrics(const std::string &p) const
{
    std::string out = m_api->metrics(p);
    out += "# HELP " + p + "http_connections Public connections held.\n# TYPE " + p + "http_connections gauge\n" + p +
        "http_connections " + std::to_string(m_server->connections()) + "\n";
    out += "# HELP " + p + "http_connections_refused_total Connections closed at accept above GATEWAY_MAX_CONNECTIONS.\n"
        "# TYPE " + p + "http_connections_refused_total counter\n" + p + "http_connections_refused_total " +
        std::to_string(m_server->refusedConnections()) + "\n";
    out += "# HELP " + p + "command_ring_refused_total Commands refused because the command ring was full.\n"
        "# TYPE " + p + "command_ring_refused_total counter\n" + p + "command_ring_refused_total " +
        std::to_string(m_bridge.refused()) + "\n";
    return out;
}

}}
