// The users store against a real PostgreSQL (tests/pg/pg_it.py starts a throwaway container and removes it):
// migration applied once under concurrency and recorded with its sha256, verify-only refusal, schema mismatch,
// a migration past its deadline (never half applied, tried again by the next call), the users round trip with hashed
// tokens, a bounded wait on an unreachable server, and the demo-token stale window over the real store (PG down with a
// cached token is served, then 503 after the stale bound).
//
// env: GW_TEST_PG_URL (the container's database), GW_TEST_PG_ADMIN_URL (the same server's postgres database, to create
// fresh databases), GW_TEST_PG_PAUSE / GW_TEST_PG_UNPAUSE (shell commands that freeze and thaw the server).
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdio>
#include <cstdlib>
#include <mutex>
#include <optional>
#include <string>
#include <thread>

#include <libpq-fe.h>

#include "Check.h"
#include "PgTestSupport.h"
#include "gateway/common/Authenticator.h"
#include "gateway/common/Crypto.h"
#include "gateway/common/PgUserStore.h"
#include "gateway/common/WorkPool.h"

using namespace openexchange::gateway;
using gwtest::env;
using gwtest::freshDatabase;
using gwtest::run;
using gwtest::sql;

namespace {

PgSettings settingsFor(const std::string &url, bool migrate = true, int workers = 2, std::int64_t timeoutMs = 2000)
{
    PgSettings s;
    s.url = url;
    s.workers = workers;
    s.statementTimeoutMs = timeoutMs;
    s.migrate = migrate;
    return s;
}

std::string hashOf(const std::string &token)
{
    return std::string(crypto::view(crypto::sha256(token)));
}

// The users schema under a normal deadline, for the cases whose store has a short one.
void schemaUp(const std::string &url)
{
    PgUserStore s(settingsFor(url, true, 1, 10'000));
    StoredUser u;
    CHECK_MSG(StoreStatus::NOT_FOUND == s.findByToken(0, hashOf("none"), u), s.state());
}

// Waits until `query` answers `want` (at most 20 s); false when it never did.
bool answers(const std::string &url, const std::string &query, const std::string &want)
{
    const auto until = std::chrono::steady_clock::now() + std::chrono::seconds(20);
    while (sql(url, query) != want)
    {
        if (std::chrono::steady_clock::now() > until)
        {
            return false;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    return true;
}

// Calls the store until the schema is verified (at most 20 s); every refused call must be UNAVAILABLE.
bool callsUntilReady(PgUserStore &s)
{
    const auto until = std::chrono::steady_clock::now() + std::chrono::seconds(20);
    StoredUser u;
    StoreStatus st = s.findByToken(0, hashOf("none"), u);
    while (StoreStatus::UNAVAILABLE == st && std::chrono::steady_clock::now() < until)
    {
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
        st = s.findByToken(0, hashOf("none"), u);
    }
    return StoreStatus::NOT_FOUND == st;
}

// The sessions still at work besides the asking one: the store's own, also after the client dropped it.
constexpr const char *OTHER_SESSIONS = "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND "
    "pid <> pg_backend_pid() AND backend_type = 'client backend' AND state <> 'idle' AND application_name <> 'locker'";

// Calls the store until the migration itself passed the deadline (a slow machine may pass it on a step before), and
// waits until the server is done with the dropped session.
void migrationPastDeadline(PgUserStore &s, const std::string &url)
{
    StoredUser u;
    bool reached = false;
    for (int i = 0; i < 40 && !reached; ++i)
    {
        CHECK(StoreStatus::UNAVAILABLE == s.findByToken(0, hashOf("none"), u));
        reached = 0 == s.state().find("migration failed");
        CHECK_MSG(answers(url, OTHER_SESSIONS, "0"), "the dropped session never ended");
    }
    CHECK_MSG(reached, s.state());
}

}

TEST(pg_migration_applies_once_under_concurrency)
{
    const std::string url = freshDatabase("gw_migrate");
    PgUserStore a(settingsFor(url));
    PgUserStore b(settingsFor(url));
    std::int64_t idA = 0;
    std::int64_t idB = 0;
    StoreStatus sa = StoreStatus::UNAVAILABLE;
    StoreStatus sb = StoreStatus::UNAVAILABLE;
    std::thread ta([&] { sa = a.reserveUserId(0, "alice", idA); });
    std::thread tb([&] { sb = b.reserveUserId(0, "bob", idB); });
    ta.join();
    tb.join();
    CHECK_MSG(StoreStatus::OK == sa && StoreStatus::OK == sb, a.state() + " / " + b.state());
    CHECK(idA != idB && idA >= 100000 && idB >= 100000);
    CHECK(sql(url, "SELECT count(*) FROM gateway_schema_migrations") == "1");
    CHECK(sql(url, "SELECT sha256 FROM gateway_schema_migrations WHERE version = 1") == embeddedMigrations().at(0).sha256);
    CHECK(sql(url, "SELECT name FROM gateway_schema_migrations WHERE version = 1") == "users");
    CHECK(a.state() == "ready");
    // the token is never stored: one 32-byte hash column, no token text column
    CHECK(sql(url, "SELECT count(*) FROM information_schema.columns WHERE table_name = 'users' AND column_name = 'token'") == "0");
    CHECK(sql(url, "SELECT data_type FROM information_schema.columns WHERE table_name = 'users' AND column_name = 'token_hash'") == "bytea");
}

TEST(pg_users_round_trip)
{
    const std::string url = freshDatabase("gw_users");
    PgUserStore s(settingsFor(url));
    std::int64_t id = 0;
    CHECK(StoreStatus::OK == s.reserveUserId(0, "alice", id));
    CHECK(100000 == id);
    const std::string t1 = hashOf("token-one");
    CHECK(StoreStatus::OK == s.insertUser(0, id, "alice", "pbkdf2$1000$AAAA$BBBB", t1));
    CHECK(sql(url, "SELECT octet_length(token_hash) FROM users WHERE user_id = 100000") == "32");
    std::int64_t other = 0;
    CHECK(StoreStatus::CONFLICT == s.reserveUserId(1, "alice", other)); // taken: no id consumed
    CHECK(StoreStatus::OK == s.reserveUserId(1, "bob", other) && 100001 == other);
    CHECK(StoreStatus::CONFLICT == s.insertUser(1, 100002, "alice", "pbkdf2$1000$AAAA$BBBB", hashOf("x")));
    StoredUser u;
    CHECK(StoreStatus::OK == s.findByUsername(0, "alice", u));
    CHECK(100000 == u.userId && u.username == "alice" && u.passwordHash == "pbkdf2$1000$AAAA$BBBB" && u.tokenHash == t1);
    CHECK(StoreStatus::NOT_FOUND == s.findByUsername(0, "nobody", u));
    CHECK(StoreStatus::OK == s.findByToken(1, t1, u) && 100000 == u.userId);
    const std::string t2 = hashOf("token-two");
    CHECK(StoreStatus::OK == s.setToken(0, 100000, t2));
    CHECK(StoreStatus::NOT_FOUND == s.findByToken(0, t1, u));
    CHECK(StoreStatus::OK == s.findByToken(0, t2, u));
    CHECK(StoreStatus::NOT_FOUND == s.clearToken(0, 100000, t1)); // only the current token clears
    CHECK(StoreStatus::OK == s.clearToken(0, 100000, t2));
    CHECK(StoreStatus::NOT_FOUND == s.findByToken(0, t2, u));
    CHECK(StoreStatus::OK == s.findByUsername(0, "alice", u) && !u.tokenHash);
    CHECK(StoreStatus::NOT_FOUND == s.setToken(0, 999999, t2));
    // the id the refused insert gave back goes first, then the sequence decides; an operator moving it is followed exactly
    sql(url, "SELECT setval('demo_user_seq', 123456)");
    CHECK(StoreStatus::OK == s.reserveUserId(0, "carol", id) && 100002 == id);
    CHECK(StoreStatus::OK == s.reserveUserId(0, "carol", id) && 123457 == id);
    // the database refuses what the gateway would refuse
    PGconn *c = PQconnectdb(url.c_str());
    PGresult *r = PQexec(c, "INSERT INTO users (user_id, username, password_hash) VALUES (5, 'Bad Name', 'pbkdf2$x')");
    CHECK(PGRES_FATAL_ERROR == PQresultStatus(r));
    PQclear(r);
    PQfinish(c);
}

// The id of a refused registration goes to the next one and the sequence stays where it is.
TEST(pg_refused_registration_gives_its_id_back)
{
    const std::string url = freshDatabase("gw_ids");
    PgUserStore s(settingsFor(url));
    std::int64_t a = 0;
    std::int64_t b = 0;
    CHECK(StoreStatus::OK == s.reserveUserId(0, "alice", a) && StoreStatus::OK == s.reserveUserId(0, "alice", b));
    CHECK(100000 == a && 100001 == b); // both asked before either row was written
    CHECK(StoreStatus::OK == s.insertUser(0, a, "alice", "pbkdf2$1000$AAAA$BBBB", hashOf("a")));
    CHECK(StoreStatus::CONFLICT == s.insertUser(1, b, "alice", "pbkdf2$1000$AAAA$BBBB", hashOf("b")));
    for (int i = 0; i < 20; ++i)
    {
        std::int64_t id = 0;
        CHECK(StoreStatus::CONFLICT == s.reserveUserId(0, "alice", id)); // taken: the returned id stays returned
        CHECK_MSG(StoreStatus::OK == s.reserveUserId(i % 2, "bob", id) && b == id, std::to_string(id));
        s.returnUserId(id);
    }
    CHECK(sql(url, "SELECT last_value FROM demo_user_seq") == "100001");
    std::int64_t id = 0;
    CHECK(StoreStatus::OK == s.reserveUserId(0, "bob", id) && b == id);
    CHECK(StoreStatus::OK == s.insertUser(0, id, "bob", "pbkdf2$1000$AAAA$BBBB", hashOf("c")));
    // an id that has a row is not free
    CHECK(StoreStatus::CONFLICT == s.insertUser(0, a, "carol", "pbkdf2$1000$AAAA$BBBB", hashOf("d")));
    CHECK(StoreStatus::OK == s.reserveUserId(0, "carol", id) && 100002 == id);
}

TEST(pg_verify_only_and_mismatch)
{
    const std::string url = freshDatabase("gw_verify");
    PgUserStore reader(settingsFor(url, false));
    StoredUser u;
    CHECK(StoreStatus::UNAVAILABLE == reader.findByToken(0, hashOf("t"), u));
    CHECK_MSG(reader.state().find("schema not applied") == 0, reader.state());
    CHECK(sql(url, "SELECT to_regclass('users') IS NULL") == "t"); // verify-only never applies anything
    PgUserStore writer(settingsFor(url));
    CHECK(StoreStatus::NOT_FOUND == writer.findByToken(0, hashOf("t"), u));
    CHECK(StoreStatus::NOT_FOUND == reader.findByToken(0, hashOf("t"), u));

    // an applied migration edited in the database (or a build carrying another file): refused, nothing applied
    sql(url, "UPDATE gateway_schema_migrations SET sha256 = 'not-the-file' WHERE version = 1");
    PgUserStore mismatched(settingsFor(url));
    CHECK(StoreStatus::UNAVAILABLE == mismatched.findByToken(0, hashOf("t"), u));
    CHECK_MSG(mismatched.state().find("schema mismatch: version 1 (users) is recorded with sha256 not-the-file") == 0,
        mismatched.state());
    CHECK(StoreStatus::UNAVAILABLE == mismatched.findByToken(1, hashOf("t"), u)); // every worker, for good
    sql(url, "UPDATE gateway_schema_migrations SET sha256 = '" + std::string(embeddedMigrations().at(0).sha256) +
        "' WHERE version = 1");
    sql(url, "INSERT INTO gateway_schema_migrations (version, name, sha256) VALUES (99, 'future', 'x')");
    PgUserStore older(settingsFor(url));
    CHECK(StoreStatus::UNAVAILABLE == older.findByToken(0, hashOf("t"), u));
    CHECK_MSG(older.state().find("schema mismatch: version 99 is recorded but unknown to this build") == 0, older.state());
}

// The first migration passes the deadline: the call is UNAVAILABLE, nothing of the migration stays, and the next calls
// of the same store apply it whole.
TEST(pg_migration_past_deadline_rolled_back_and_retried)
{
    const std::string url = freshDatabase("gw_late");
    // the record table alone, held by another session: the migration creates its sequence and table, then waits here
    sql(url, "CREATE TABLE gateway_schema_migrations (version INT PRIMARY KEY, name TEXT NOT NULL, sha256 TEXT NOT NULL, "
        "applied_at TIMESTAMPTZ NOT NULL DEFAULT now())");
    PGconn *locker = PQconnectdb(url.c_str());
    PGresult *r = PQexec(locker, "SET application_name = 'locker'; BEGIN; LOCK TABLE gateway_schema_migrations IN SHARE MODE");
    CHECK_MSG(PGRES_COMMAND_OK == PQresultStatus(r), PQresultErrorMessage(r));
    PQclear(r);
    PgUserStore s(settingsFor(url, true, 1, 500));
    migrationPastDeadline(s, url);
    CHECK(sql(url, "SELECT count(*) FROM gateway_schema_migrations") == "0");
    CHECK(sql(url, "SELECT to_regclass('users') IS NULL AND to_regclass('demo_user_seq') IS NULL") == "t");
    PQclear(PQexec(locker, "COMMIT"));
    PQfinish(locker);
    CHECK_MSG(callsUntilReady(s), s.state());
    CHECK(s.state() == "ready");
    CHECK(sql(url, "SELECT count(*) FROM gateway_schema_migrations") == "1");
    CHECK(sql(url, "SELECT to_regclass('users') IS NOT NULL AND to_regclass('demo_user_seq') IS NOT NULL") == "t");
}

// The client leaves at its deadline while no single statement is over the server's: the server may still commit. Then
// the migration is there whole and recorded, and the next calls verify it instead of applying it again.
TEST(pg_migration_committed_after_deadline_is_not_applied_twice)
{
    const std::string url = freshDatabase("gw_late_commit");
    const char *slow = "CREATE TABLE users (token_hash BYTEA, user_id BIGINT, username TEXT, password_hash TEXT, "
        "token_issued_at TIMESTAMPTZ);\nSELECT pg_sleep(1.3);\nSELECT pg_sleep(1.3);\nCREATE TABLE late_b (x INT);";
    PgUserStore s(settingsFor(url), { Migration{ 1, "slow", slow, "sha-of-slow" } });
    migrationPastDeadline(s, url);
    const std::string recorded = sql(url, "SELECT count(*) FROM gateway_schema_migrations");
    const std::string tables = sql(url, "SELECT count(*) FROM pg_tables WHERE tablename IN ('users', 'late_b')");
    std::printf("after the deadline: recorded=%s tables=%s\n", recorded.c_str(), tables.c_str());
    CHECK_MSG("1" == recorded && "2" == tables, "recorded " + recorded + ", tables " + tables);
    CHECK_MSG(callsUntilReady(s), s.state());
    CHECK(sql(url, "SELECT count(*) FROM gateway_schema_migrations") == "1");
}

TEST(pg_unreachable_is_bounded)
{
    // nothing listens: refused at once
    PgUserStore closed(settingsFor("postgresql://gw@127.0.0.1:1/gw", true, 1, 500));
    StoredUser u;
    auto t0 = std::chrono::steady_clock::now();
    CHECK(StoreStatus::UNAVAILABLE == closed.findByToken(0, hashOf("t"), u));
    CHECK(std::chrono::steady_clock::now() - t0 < std::chrono::milliseconds(1500));
    CHECK_MSG(closed.state().find("connect failed") == 0, closed.state());

    // a frozen server: the statement deadline bounds the wait, then the connection is replaced
    const std::string url = freshDatabase("gw_frozen");
    schemaUp(url);
    PgUserStore s(settingsFor(url, true, 1, 500));
    CHECK(StoreStatus::NOT_FOUND == s.findByToken(0, hashOf("t"), u));
    run("GW_TEST_PG_PAUSE");
    t0 = std::chrono::steady_clock::now();
    const StoreStatus st = s.findByToken(0, hashOf("t"), u);
    const auto waited = std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - t0);
    run("GW_TEST_PG_UNPAUSE");
    CHECK(StoreStatus::UNAVAILABLE == st);
    CHECK_MSG(waited < std::chrono::milliseconds(1500), std::to_string(waited.count()) + " ms for a 500 ms deadline");
    CHECK(StoreStatus::NOT_FOUND == s.findByToken(0, hashOf("t"), u)); // reconnected
    CHECK(s.state() == "ready");
}

TEST(pg_demo_token_stale_window)
{
    const std::string url = freshDatabase("gw_stale");
    schemaUp(url);
    PgSettings ps = settingsFor(url, true, 1, 500);
    ps.retryMs = 300;
    PgUserStore store(ps);
    WorkPool pool("t-pg-auth", 1, 8);
    pool.start();
    std::atomic<std::int64_t> clock{ 1'000'000 };
    AuthenticatorSettings as;
    as.modes = auth_mode::DEMO;
    as.tokenCacheTtlMs = 5000;
    as.tokenStaleMs = 60'000;
    Authenticator auth(as, AuthMaterial{}, &store, &pool, [&] { return clock.load(); });
    const std::string token = newDemoToken();
    std::int64_t id = 0;
    CHECK(StoreStatus::OK == store.reserveUserId(0, "alice", id));
    CHECK(StoreStatus::OK == store.insertUser(0, id, "alice", "pbkdf2$1000$AAAA$BBBB", hashOf(token)));
    auto resolve = [&]() {
        std::mutex m;
        std::condition_variable cv;
        std::optional<AuthResult> out;
        CredentialHeaders h;
        const std::string header = "Bearer " + token;
        h.authorization = header;
        auth.resolve(h, [&](AuthResult r) {
            std::lock_guard<std::mutex> l(m);
            out = r;
            cv.notify_all();
        });
        std::unique_lock<std::mutex> l(m);
        cv.wait_for(l, std::chrono::seconds(10), [&] { return out.has_value(); });
        return out.value_or(AuthResult{});
    };
    CHECK(AuthOutcome::OK == resolve().outcome);
    run("GW_TEST_PG_PAUSE");
    clock += 6000; // past the TTL: the store is asked, cannot answer, the cached entry is served
    const AuthResult stale = resolve();
    clock += 60'000; // past the stale bound: 503, never 401
    const AuthResult gone = resolve();
    run("GW_TEST_PG_UNPAUSE");
    CHECK_MSG(AuthOutcome::OK == stale.outcome && 1 == auth.staleServed(), stale.detail);
    CHECK_MSG(AuthOutcome::UNAVAILABLE == gone.outcome, gone.detail);
    // the failed connect of `gone` holds reconnects back for GATEWAY_PG_RETRY_MS (300 ms here): a call inside that
    // window fails at once, the first one after it reconnects
    const auto back = std::chrono::steady_clock::now();
    AuthResult again = resolve();
    while (AuthOutcome::OK != again.outcome && std::chrono::steady_clock::now() - back < std::chrono::seconds(3))
    {
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
        again = resolve();
    }
    CHECK_MSG(AuthOutcome::OK == again.outcome, again.detail);
    pool.stop(5000);
}
