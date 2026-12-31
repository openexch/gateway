#include "gateway/common/PgUserStore.h"

#include <algorithm>
#include <chrono>
#include <cstring>
#include <map>
#include <thread>

#include "gateway/common/Crypto.h"
#include "gateway/common/FrontLog.h"

namespace openexchange { namespace gateway {

namespace {

// pg_advisory_lock key of the migration step: the eight bytes "gwschema" as a big-endian int64
constexpr const char *MIGRATION_LOCK_KEY = "7455554578925579617";

using pg::Exec;
using pg::nowNs;
using pg::Result;

// The server's DETAIL line may show a row (its name and hash): the first line only goes to a log or to health.
std::string firstLine(const std::string &error)
{
    return error.substr(0, error.find('\n'));
}

std::string unhex(const char *text)
{
    std::string out;
    const std::size_t n = std::strlen(text);
    auto v = [](char c) { return c <= '9' ? c - '0' : (c | 0x20) - 'a' + 10; };
    for (std::size_t i = 0; i + 1 < n; i += 2)
    {
        out += static_cast<char>((v(text[i]) << 4) | v(text[i + 1]));
    }
    return out;
}

}

const char *nameOf(StoreStatus s) noexcept
{
    switch (s)
    {
        case StoreStatus::OK: return "OK";
        case StoreStatus::NOT_FOUND: return "NOT_FOUND";
        case StoreStatus::CONFLICT: return "CONFLICT";
        case StoreStatus::NO_ID_LEFT: return "NO_ID_LEFT";
        case StoreStatus::UNAVAILABLE: return "UNAVAILABLE";
    }
    return "?";
}

PgUserStore::PgUserStore(PgSettings settings, std::vector<Migration> migrations) :
    m_settings(std::move(settings)), m_migrations(std::move(migrations)),
    m_state(m_settings.migrate ? "schema not applied yet" : "not connected"), m_schemaPool("gw-pg-schema", 1, 1)
{
    for (int i = 0; i < m_settings.workers; ++i)
    {
        m_conns.push_back(std::make_unique<PgConn>());
    }
}

PgUserStore::~PgUserStore()
{
    stopSchema(5000);
}

void PgUserStore::note(const char *what, const std::string &error)
{
    const std::string detail = firstLine(error);
    m_failures.fetch_add(1, std::memory_order_relaxed);
    m_degraded.store(true, std::memory_order_release);
    {
        std::lock_guard<std::mutex> lock(m_stateMutex);
        if (!m_mismatch.load())
        {
            m_state = std::string(what) + ": " + detail;
        }
    }
    std::uint64_t held = 0;
    if (!m_warns.take(m_settings.retryMs * 1'000'000, held))
    {
        return;
    }
    if (0 == held)
    {
        frontLog(FrontLevel::WARN, "users store: %s: %s", what, detail.c_str());
    }
    else
    {
        frontLog(FrontLevel::WARN, "users store: %s: %s (%llu similar lines held back)", what, detail.c_str(),
            static_cast<unsigned long long>(held));
    }
}

std::string PgUserStore::state() const
{
    std::lock_guard<std::mutex> lock(m_stateMutex);
    return m_state;
}

void PgUserStore::setReady()
{
    std::lock_guard<std::mutex> lock(m_stateMutex);
    m_state = "ready";
}

PgUserStore::Schema PgUserStore::verify(PgConn &c, std::vector<const Migration *> &missing, const char *&step,
    std::string &error)
{
    const std::int64_t t = m_settings.statementTimeoutMs;
    Result r;
    missing.clear();
    if (Exec::OK != c.exec("SELECT to_regclass('gateway_schema_migrations') IS NOT NULL", {}, t, r, error, false))
    {
        step = "schema check";
        return Schema::FAILED;
    }
    std::map<int, std::string> applied;
    std::map<int, std::string> olderBuilds;
    if (0 == std::strcmp("t", PQgetvalue(r.get(), 0, 0)))
    {
        // through the row as JSON: a table from before the column was there has no answer
        if (Exec::OK != c.exec("SELECT version, sha256, coalesce(to_jsonb(m) ->> 'older_builds', '') FROM "
                               "gateway_schema_migrations m ORDER BY version", {}, t, r, error, false))
        {
            step = "schema read";
            return Schema::FAILED;
        }
        for (int i = 0; i < PQntuples(r.get()); ++i)
        {
            applied[std::atoi(PQgetvalue(r.get(), i, 0))] = PQgetvalue(r.get(), i, 1);
            olderBuilds[std::atoi(PQgetvalue(r.get(), i, 0))] = PQgetvalue(r.get(), i, 2);
        }
    }
    else
    {
        error = "gateway_schema_migrations does not exist (oe-gateway applies it)";
    }
    std::string mismatch;
    int newer = 0;
    for (const auto &[version, sha] : applied)
    {
        const Migration *known = nullptr;
        for (const Migration &m : m_migrations)
        {
            known = m.version == version ? &m : known;
        }
#ifdef GW_NC_SCHEMA_ANSWER
        const bool goesOn = "no" != olderBuilds[version]; // test-only control: a missing answer counts as yes
#else
        const bool goesOn = "yes" == olderBuilds[version];
#endif
        if (nullptr == known && goesOn && !m_migrations.empty() && version > m_migrations.back().version)
        {
            newer = version;
        }
        else if (nullptr == known)
        {
            mismatch = "version " + std::to_string(version) + " is recorded but unknown to this build";
        }
        else if (sha != known->sha256)
        {
            mismatch = "version " + std::to_string(version) + " (" + known->name + ") is recorded with sha256 " + sha +
                ", this build carries " + known->sha256;
        }
    }
    for (const Migration &m : m_migrations)
    {
        if (newer > 0 && 0 == applied.count(m.version))
        {
            mismatch = "version " + std::to_string(m.version) + " (" + m.name + ") is missing below version " +
                std::to_string(newer) + " of a newer build";
        }
    }
    if (!mismatch.empty())
    {
        step = "schema mismatch";
        error = mismatch;
        if (!m_mismatch.exchange(true))
        {
            {
                std::lock_guard<std::mutex> lock(m_stateMutex);
                m_state = "schema mismatch: " + mismatch;
            }
            frontLog(FrontLevel::CRITICAL, "users store: schema mismatch: %s; every auth call answers 503 until the "
                "database and the build agree", mismatch.c_str());
        }
        return Schema::MISMATCH;
    }
    for (const Migration &m : m_migrations)
    {
        if (0 == applied.count(m.version))
        {
            missing.push_back(&m);
        }
    }
    if (missing.empty())
    {
        if (newer > 0 && !m_newerNoted.exchange(true))
        {
            frontLog(FrontLevel::INFO, "users store: the database has version %d of a newer build, which says that older "
                "builds may go on", newer);
        }
        return Schema::READY;
    }
    step = "schema not applied";
    if (!applied.empty())
    {
        error = "version " + std::to_string(missing.front()->version) + " (" + missing.front()->name + ") is not applied";
    }
    return Schema::MISSING;
}

// One try of the schema thread on its connection. A failure leaves the advisory lock and an open transaction to the
// close of the connection.
PgUserStore::Schema PgUserStore::apply(PgConn &c, const char *&step, std::string &error)
{
    std::vector<const Migration *> missing;
    const Schema before = verify(c, missing, step, error);
    if (Schema::MISSING != before)
    {
        return before;
    }
    const std::int64_t t = m_settings.statementTimeoutMs;
    Result r;
    if (Exec::OK != c.exec(std::string("SELECT pg_try_advisory_lock(") + MIGRATION_LOCK_KEY + ")", {}, t, r, error, false))
    {
        step = "schema lock";
        return Schema::FAILED;
    }
    if (0 != std::strcmp("t", PQgetvalue(r.get(), 0, 0)))
    {
        step = "schema lock";
        error = "another session is applying the schema";
        return Schema::FAILED;
    }
    if (Exec::OK != c.exec("CREATE TABLE IF NOT EXISTS gateway_schema_migrations (version INT PRIMARY KEY, "
                           "name TEXT NOT NULL, sha256 TEXT NOT NULL, applied_at TIMESTAMPTZ NOT NULL DEFAULT now(), "
                           "older_builds TEXT)",
                        {}, t, r, error, false))
    {
        step = "schema table";
        return Schema::FAILED;
    }
    // a table from before the column; looked up first, because the ALTER waits for every reader
    if (Exec::OK != c.exec("DO $$ BEGIN IF NOT EXISTS (SELECT FROM pg_attribute WHERE attrelid = "
                           "'gateway_schema_migrations'::regclass AND attname = 'older_builds' AND NOT attisdropped) THEN "
                           "ALTER TABLE gateway_schema_migrations ADD COLUMN older_builds TEXT; END IF; END $$",
                        {}, t, r, error, false))
    {
        step = "schema table";
        return Schema::FAILED;
    }
    const Schema locked = verify(c, missing, step, error); // again: another gateway may have finished before the lock
    if (Schema::MISSING != locked)
    {
        return locked;
    }
    for (const Migration *m : missing)
    {
        const std::string script = std::string("BEGIN;\n") + m->sql +
            "\nINSERT INTO gateway_schema_migrations (version, name, sha256, older_builds) VALUES (" +
            std::to_string(m->version) + ", '" + m->name + "', '" + m->sha256 + "', '" + (m->olderBuilds ? "yes" : "no") +
            "');\nCOMMIT;";
        if (Exec::OK != c.exec(script, {}, m_settings.schemaTimeoutMs, r, error, true))
        {
            step = "migration failed";
            return Schema::FAILED;
        }
        frontLog(FrontLevel::INFO, "users store: applied migration V%03d %s (sha256 %s)", m->version, m->name, m->sha256);
    }
    return Schema::READY;
}

void PgUserStore::runSchema()
{
    PgConn c;
    c.cancelWith(&m_schemaStop);
    pg::CauseLog causes;
    while (!m_schemaStop.load(std::memory_order_acquire))
    {
        const char *step = "connect failed";
        std::string error;
        Schema s = Schema::FAILED;
        m_connectAttempts.fetch_add(1, std::memory_order_relaxed);
        // statement_timeout of the session: the migration's; the client's deadline bounds the connect and every other
        // statement. The keepalives end the wait for a server that is gone; the server's own (about a minute) end this
        // session, and with it the advisory lock, when this host is gone.
        m_schemaConnecting.store(true, std::memory_order_seq_cst);
        const bool connected = c.connect(m_settings.url, m_settings.schemaTimeoutMs, error,
            { "SET tcp_keepalives_idle = 30", "SET tcp_keepalives_interval = 10", "SET tcp_keepalives_count = 3",
                pg::RAISE_SYNCHRONOUS_COMMIT },
            m_settings.statementTimeoutMs,
            { { "keepalives", "1" }, { "keepalives_idle", "5" }, { "keepalives_interval", "2" },
                { "keepalives_count", "3" } });
        m_schemaConnecting.store(false, std::memory_order_seq_cst);
        if (connected && !m_schemaStop.load(std::memory_order_seq_cst))
        {
            s = apply(c, step, error);
            if (Schema::READY == s)
            {
                readUserIds(c);
                readSentFunding(c);
            }
        }
        c.close();
        if (m_schemaStop.load(std::memory_order_acquire) || Schema::MISMATCH == s)
        {
            return;
        }
        if (Schema::READY == s)
        {
            setReady();
            m_schemaVerified.store(true, std::memory_order_release);
            frontLog(FrontLevel::INFO, "users store: schema ready");
            return;
        }
        m_failures.fetch_add(1, std::memory_order_relaxed);
        error = firstLine(error);
        {
            std::lock_guard<std::mutex> lock(m_stateMutex);
            m_state = std::string("schema not applied, retrying: ") + step + ": " + error;
        }
        if (causes.take(std::string(step) + ": " + error, nowNs()))
        {
            frontLog(FrontLevel::WARN, "users store: schema not applied, retrying every %lld ms: %s: %s",
                static_cast<long long>(m_settings.retryMs), step, error.c_str());
        }
        const std::int64_t until = nowNs() + m_settings.retryMs * 1'000'000;
        while (nowNs() < until && !m_schemaStop.load(std::memory_order_acquire))
        {
            std::this_thread::sleep_for(std::chrono::milliseconds(std::min<std::int64_t>(50, m_settings.retryMs)));
        }
    }
}

void PgUserStore::startSchema()
{
    if (m_settings.migrate && !m_schemaStarted.exchange(true))
    {
        m_schemaPool.trySubmit([this](int) { runSchema(); });
        m_schemaPool.start();
    }
}

bool PgUserStore::stopSchema(std::int64_t boundMs)
{
    m_schemaStop.store(true, std::memory_order_seq_cst);
    // Past the bound only a host name lookup keeps a connect: libpq waits for the resolver in the call. That thread has
    // no session and no lock, and it touches the database no more once it sees the stop.
    return m_schemaPool.stop(boundMs) || m_schemaConnecting.load(std::memory_order_seq_cst);
}

PgConn *PgUserStore::ready(int worker)
{
    if (m_mismatch.load(std::memory_order_acquire) || worker < 0 || worker >= static_cast<int>(m_conns.size()))
    {
        return nullptr;
    }
    if (m_settings.migrate && !schemaReady())
    {
        m_failures.fetch_add(1, std::memory_order_relaxed);
        return nullptr; // the schema thread's work, never a call's
    }
    PgConn &c = *m_conns[static_cast<std::size_t>(worker)];
    if (!c.ok())
    {
        if (c.counted)
        {
            c.counted = false;
            m_connected.fetch_sub(1, std::memory_order_relaxed);
        }
        if (nowNs() < m_retryAtNs.load(std::memory_order_acquire))
        {
            m_failures.fetch_add(1, std::memory_order_relaxed);
            return nullptr; // a connect failed moments ago: fail fast until the retry time
        }
        m_connectAttempts.fetch_add(1, std::memory_order_relaxed);
        std::string error;
        // a deposit noted as sent must still be noted after a crash of the server
        if (!c.connect(m_settings.url, m_settings.statementTimeoutMs, error, { pg::RAISE_SYNCHRONOUS_COMMIT }))
        {
            m_retryAtNs.store(nowNs() + m_settings.retryMs * 1'000'000, std::memory_order_release);
            note("connect failed", error);
            return nullptr;
        }
        c.counted = true;
        m_connected.fetch_add(1, std::memory_order_relaxed);
    }
    if (m_schemaVerified.load(std::memory_order_acquire))
    {
        if (m_degraded.exchange(false, std::memory_order_acq_rel))
        {
            setReady();
        }
        return &c;
    }
    std::vector<const Migration *> missing;
    const char *step = "";
    std::string error;
    const Schema s = verify(c, missing, step, error);
    if (Schema::READY != s)
    {
        note(step, error);
        return nullptr;
    }
    m_schemaVerified.store(true, std::memory_order_release);
    m_degraded.store(false, std::memory_order_release);
    setReady();
    return &c;
}

StoreStatus PgUserStore::reserveUserId(int worker, const std::string &username, std::int64_t &userId)
{
    PgConn *c = ready(worker);
    if (nullptr == c)
    {
        return StoreStatus::UNAVAILABLE;
    }
    std::int64_t returned = 0; // an id of a refused registration goes first: the sequence is not advanced
    {
        std::lock_guard<std::mutex> lock(m_returnedMutex);
        if (!m_returned.empty())
        {
            returned = m_returned.back();
            m_returned.pop_back();
        }
    }
    Result r;
    std::string error;
    const std::string next = 0 != returned ? std::to_string(returned) + "::bigint" : "nextval('demo_user_seq')";
    if (Exec::OK != c->exec("SELECT CASE WHEN EXISTS (SELECT 1 FROM users WHERE username = $1) THEN NULL "
                            "ELSE " + next + " END",
                        { username }, m_settings.statementTimeoutMs, r, error, false))
    {
        returnUserId(returned);
        if ("2200H" == c->lastSqlState()) // sequence_generator_limit_exceeded
        {
            m_failures.fetch_add(1, std::memory_order_relaxed);
            std::uint64_t held = 0;
            if (m_idsWarns.take(60'000'000'000, held))
            {
                frontLog(FrontLevel::CRITICAL, "users store: every user id is given out (demo_user_seq): no new user can "
                    "register");
            }
            return StoreStatus::NO_ID_LEFT;
        }
        note("reserve user id", error);
        return StoreStatus::UNAVAILABLE;
    }
    if (PQgetisnull(r.get(), 0, 0))
    {
        returnUserId(returned);
        return StoreStatus::CONFLICT;
    }
    userId = std::atoll(PQgetvalue(r.get(), 0, 0));
    if (0 == returned)
    {
        if (!userIds())
        {
            readUserIds(*c); // another process applied the schema
        }
        noteUserIds(userId);
    }
    return StoreStatus::OK;
}

// A failure leaves the range unknown: nothing but the warning and its numbers needs it.
void PgUserStore::readUserIds(PgConn &c)
{
    Result r;
    std::string error;
    if (Exec::OK != c.exec("SELECT s.seqmin, s.seqmax, CASE WHEN q.is_called THEN q.last_value ELSE 0 END FROM "
                           "pg_sequence s, demo_user_seq q WHERE s.seqrelid = 'demo_user_seq'::regclass",
                        {}, m_settings.statementTimeoutMs, r, error, false) || 1 != PQntuples(r.get()))
    {
        return;
    }
    {
        std::lock_guard<std::mutex> lock(m_idsMutex);
        m_ids = UserIdRange{ std::atoll(PQgetvalue(r.get(), 0, 0)), std::atoll(PQgetvalue(r.get(), 0, 1)), 0 };
    }
    noteUserIds(std::atoll(PQgetvalue(r.get(), 0, 2)));
}

// The highest id given out, and a WARN for each percent from USER_IDS_WARN_PERCENT on.
void PgUserStore::noteUserIds(std::int64_t last)
{
    UserIdRange ids;
    {
        std::lock_guard<std::mutex> lock(m_idsMutex);
        if (!m_ids)
        {
            return;
        }
        m_ids->last = std::max(m_ids->last, last);
        ids = *m_ids;
        if (ids.usedPercent() < USER_IDS_WARN_PERCENT || ids.usedPercent() <= m_idsWarned)
        {
            return;
        }
        m_idsWarned = ids.usedPercent();
    }
    frontLog(FrontLevel::WARN, "users store: %d%% of the user ids are given out, %lld are left (demo_user_seq): no new "
        "user can register without one", ids.usedPercent(), static_cast<long long>(ids.left()));
}

std::optional<UserIdRange> PgUserStore::userIds() const
{
    std::lock_guard<std::mutex> lock(m_idsMutex);
    return m_ids;
}

void PgUserStore::returnUserId(std::int64_t userId)
{
    if (userId <= 0)
    {
        return;
    }
    std::lock_guard<std::mutex> lock(m_returnedMutex);
    m_returned.push_back(userId);
}

StoreStatus PgUserStore::noteFunding(int worker, std::int64_t userId, std::int32_t assetId, FundingNote note_)
{
    PgConn *c = ready(worker);
    if (nullptr == c)
    {
        return StoreStatus::UNAVAILABLE;
    }
    Result r;
    std::string error;
    if (Exec::OK != c->exec("UPDATE users SET "
                            "open_funding = array_remove(open_funding, $2::int) || CASE WHEN $3 = 'open' THEN "
                            "ARRAY[$2::int] ELSE '{}'::int[] END, "
                            "sent_funding = array_remove(sent_funding, $2::int) || CASE WHEN $3 = 'sent' THEN "
                            "ARRAY[$2::int] ELSE '{}'::int[] END WHERE user_id = $1",
                        { std::to_string(userId), std::to_string(assetId),
                            FundingNote::OPEN == note_ ? "open" : FundingNote::SENT == note_ ? "sent" : "none" },
                        m_settings.statementTimeoutMs, r, error, false))
    {
        note("note a registration deposit", error);
        return StoreStatus::UNAVAILABLE;
    }
    return 0 == std::strcmp("1", PQcmdTuples(r.get())) ? StoreStatus::OK : StoreStatus::NOT_FOUND;
}

StoreStatus PgUserStore::takeOpenFunding(int worker, std::int64_t userId, const std::vector<std::int32_t> &wanted,
    std::vector<std::int32_t> &taken)
{
    taken.clear();
    PgConn *c = ready(worker);
    if (nullptr == c)
    {
        return StoreStatus::UNAVAILABLE;
    }
    std::string assets = "{";
    for (const std::int32_t assetId : wanted)
    {
        assets += (1 == assets.size() ? "" : ",") + std::to_string(assetId);
    }
    assets += "}";
    // The row lock comes first, so of two at once the second one finds nothing. Test-only controls: without the lock
    // both get it; without the move it is still open after a stop.
#ifdef GW_NC_FUNDING_NO_LOCK
#define GW_FUNDING_LOCK ""
#else
#define GW_FUNDING_LOCK "FOR UPDATE"
#endif
#ifdef GW_NC_FUNDING_PEEK
#define GW_FUNDING_MOVE "AND false "
#else
#define GW_FUNDING_MOVE ""
#endif
    Result r;
    std::string error;
    if (Exec::OK != c->exec("WITH had AS MATERIALIZED (SELECT user_id, ARRAY(SELECT unnest(open_funding) INTERSECT "
                            "SELECT unnest($2::int[])) AS now FROM users WHERE user_id = $1 AND open_funding && $2::int[] "
                            GW_FUNDING_LOCK "), moved AS (UPDATE users u SET open_funding = ARRAY(SELECT "
                            "unnest(u.open_funding) EXCEPT SELECT unnest(had.now)), sent_funding = ARRAY(SELECT "
                            "unnest(u.sent_funding) UNION SELECT unnest(had.now)) FROM had WHERE u.user_id = had.user_id "
                            GW_FUNDING_MOVE ") SELECT unnest(now) FROM had",
                        { std::to_string(userId), assets }, m_settings.statementTimeoutMs, r, error, false))
    {
        note("take the open registration deposits", error);
        return StoreStatus::UNAVAILABLE;
    }
    for (int i = 0; i < PQntuples(r.get()); ++i)
    {
        taken.push_back(std::atoi(PQgetvalue(r.get(), i, 0)));
    }
    return StoreStatus::OK;
}

// For the metric only: a failure leaves it at 0, with a warning.
void PgUserStore::readSentFunding(PgConn &c)
{
    Result r;
    std::string error;
    if (Exec::OK != c.exec("SELECT coalesce(sum(cardinality(sent_funding)), 0) FROM users WHERE sent_funding <> '{}'", {},
                        m_settings.statementTimeoutMs, r, error, false) || 1 != PQntuples(r.get()))
    {
        frontLog(FrontLevel::WARN, "users store: the registration deposits whose end is not known were not counted: %s",
            firstLine(error).c_str());
        return;
    }
    m_sentFunding.store(std::atoll(PQgetvalue(r.get(), 0, 0)), std::memory_order_relaxed);
}

StoreStatus PgUserStore::insertUser(int worker, std::int64_t userId, const std::string &username,
    const std::string &passwordHash, const std::string &tokenHash)
{
    PgConn *c = ready(worker);
    if (nullptr == c)
    {
        returnUserId(userId); // no connection: the insert was never sent
        return StoreStatus::UNAVAILABLE;
    }
    Result r;
    std::string error;
    const Exec e = c->exec("INSERT INTO users (user_id, username, password_hash, token_hash, token_issued_at) "
                           "VALUES ($1, $2, $3, decode($4, 'hex'), now()) ON CONFLICT (username) DO NOTHING",
        { std::to_string(userId), username, passwordHash, crypto::hex(tokenHash) }, m_settings.statementTimeoutMs, r,
        error, false);
    if (Exec::UNIQUE == e)
    {
        return StoreStatus::CONFLICT; // the id itself has a row: it is not free
    }
    if (Exec::OK != e)
    {
        note("insert user", error); // the row may have been written: the id stays used
        return StoreStatus::UNAVAILABLE;
    }
    if (0 != std::strcmp("1", PQcmdTuples(r.get())))
    {
        returnUserId(userId); // the username was taken meanwhile: no row, the id is free
        return StoreStatus::CONFLICT;
    }
    return StoreStatus::OK;
}

namespace {

void readUser(PGresult *r, StoredUser &out)
{
    out.userId = std::atoll(PQgetvalue(r, 0, 0));
    out.username = PQgetvalue(r, 0, 1);
    out.passwordHash = PQgetvalue(r, 0, 2);
    if (PQgetisnull(r, 0, 3))
    {
        out.tokenHash.reset();
    }
    else
    {
        out.tokenHash = unhex(PQgetvalue(r, 0, 3));
    }
}

}

StoreStatus PgUserStore::findByUsername(int worker, const std::string &username, StoredUser &out)
{
    PgConn *c = ready(worker);
    if (nullptr == c)
    {
        return StoreStatus::UNAVAILABLE;
    }
    Result r;
    std::string error;
    if (Exec::OK != c->exec("SELECT user_id, username, password_hash, encode(token_hash, 'hex'), pending, "
                            "open_funding <> '{}' FROM users "
                            "WHERE username = $1",
                        { username }, m_settings.statementTimeoutMs, r, error, false))
    {
        note("find by username", error);
        return StoreStatus::UNAVAILABLE;
    }
    if (0 == PQntuples(r.get()))
    {
        return StoreStatus::NOT_FOUND;
    }
    readUser(r.get(), out);
    out.pending = 0 == std::strcmp("t", PQgetvalue(r.get(), 0, 4));
    out.openFunding = 0 == std::strcmp("t", PQgetvalue(r.get(), 0, 5));
    return StoreStatus::OK;
}

StoreStatus PgUserStore::findByToken(int worker, const std::string &tokenHash, StoredUser &out)
{
    PgConn *c = ready(worker);
    if (nullptr == c)
    {
        return StoreStatus::UNAVAILABLE;
    }
    Result r;
    std::string error;
    if (Exec::OK != c->exec("SELECT user_id, username, password_hash, encode(token_hash, 'hex') FROM users "
                            "WHERE token_hash = decode($1, 'hex')",
                        { crypto::hex(tokenHash) }, m_settings.statementTimeoutMs, r, error, false))
    {
        note("find by token", error);
        return StoreStatus::UNAVAILABLE;
    }
    if (0 == PQntuples(r.get()))
    {
        return StoreStatus::NOT_FOUND;
    }
    readUser(r.get(), out);
    return StoreStatus::OK;
}

StoreStatus PgUserStore::setToken(int worker, std::int64_t userId, const std::string &tokenHash)
{
    PgConn *c = ready(worker);
    if (nullptr == c)
    {
        return StoreStatus::UNAVAILABLE;
    }
    Result r;
    std::string error;
    const Exec e = c->exec("UPDATE users SET token_hash = decode($2, 'hex'), token_issued_at = now() WHERE user_id = $1",
        { std::to_string(userId), crypto::hex(tokenHash) }, m_settings.statementTimeoutMs, r, error, false);
    if (Exec::UNIQUE == e)
    {
        return StoreStatus::CONFLICT;
    }
    if (Exec::OK != e)
    {
        note("set token", error);
        return StoreStatus::UNAVAILABLE;
    }
    return 0 == std::strcmp("1", PQcmdTuples(r.get())) ? StoreStatus::OK : StoreStatus::NOT_FOUND;
}

StoreStatus PgUserStore::clearToken(int worker, std::int64_t userId, const std::string &tokenHash)
{
    PgConn *c = ready(worker);
    if (nullptr == c)
    {
        return StoreStatus::UNAVAILABLE;
    }
    Result r;
    std::string error;
    if (Exec::OK != c->exec("UPDATE users SET token_hash = NULL, token_issued_at = NULL "
                            "WHERE user_id = $1 AND token_hash = decode($2, 'hex')",
                        { std::to_string(userId), crypto::hex(tokenHash) }, m_settings.statementTimeoutMs, r, error,
                        false))
    {
        note("clear token", error);
        return StoreStatus::UNAVAILABLE;
    }
    return 0 == std::strcmp("1", PQcmdTuples(r.get())) ? StoreStatus::OK : StoreStatus::NOT_FOUND;
}

}}
