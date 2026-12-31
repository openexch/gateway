// The users store against a real PostgreSQL (tests/pg/pg_it.py starts a throwaway container and removes it):
// migration applied once under concurrency and recorded with its sha256, verify-only refusal, schema mismatch,
// the schema thread (its own deadline, two at once, never half applied, tried again, a bounded stop), the users round
// trip with hashed tokens, a bounded wait on an unreachable server, the demo-token stale window over the real store (PG
// down with a cached token is served, then 503 after the stale bound), and the server's notices and errors as log lines.
//
// env: GW_TEST_PG_URL (the container's database), GW_TEST_PG_ADMIN_URL (the same server's postgres database, to create
// fresh databases), GW_TEST_PG_PAUSE / GW_TEST_PG_UNPAUSE (shell commands that freeze and thaw the server).
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdio>
#include <cstdlib>
#include <functional>
#include <map>
#include <mutex>
#include <optional>
#include <string>
#include <thread>

#include <libpq-fe.h>
#include <unistd.h>

#include "CapturedStderr.h"
#include "Check.h"
#include "PgTestSupport.h"
#include "gateway/common/Authenticator.h"
#include "gateway/common/Crypto.h"
#include "gateway/common/FrontLog.h"
#include "gateway/common/PgConn.h"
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

// Waits until `ok` (at most 20 s); false when it never was.
bool within(const std::function<bool()> &ok)
{
    const auto until = std::chrono::steady_clock::now() + std::chrono::seconds(20);
    while (!ok())
    {
        if (std::chrono::steady_clock::now() > until)
        {
            return false;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    return true;
}

bool shows(const PgUserStore &s, const char *text)
{
    return std::string::npos != s.state().find(text);
}

StoreStatus lookup(PgUserStore &s)
{
    StoredUser u;
    return s.findByToken(0, hashOf("none"), u);
}

// What the process wrote to stderr while `body` ran.
std::string stderrOf(const std::function<void()> &body)
{
    std::fflush(stderr);
    std::FILE *file = std::tmpfile();
    const int saved = ::dup(2);
    ::dup2(::fileno(file), 2);
    body();
    std::fflush(stderr);
    ::dup2(saved, 2);
    ::close(saved);
    std::string out;
    std::rewind(file);
    for (int c = std::fgetc(file); EOF != c; c = std::fgetc(file))
    {
        out += static_cast<char>(c);
    }
    std::fclose(file);
    std::fputs(out.c_str(), stderr);
    return out;
}

int count(const std::string &text, const std::string &what)
{
    int n = 0;
    for (std::size_t at = text.find(what); std::string::npos != at; at = text.find(what, at + 1))
    {
        ++n;
    }
    return n;
}

// Creates the relations of V001 the store reads, in two halves with a pause of `seconds` between them.
std::string slowMigration(const char *seconds)
{
    return std::string("CREATE TABLE users (token_hash BYTEA, user_id BIGINT, username TEXT, password_hash TEXT);\n"
        "SELECT pg_sleep(") + seconds + ");\nCREATE TABLE late_b (x INT);";
}

// Waits until `query` answers `want`.
bool answers(const std::string &url, const std::string &query, const std::string &want)
{
    return within([&] { return sql(url, query) == want; });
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
    std::thread ta([&] { sa = gwtest::schemaUp(a) ? a.reserveUserId(0, "alice", idA) : sa; });
    std::thread tb([&] { sb = gwtest::schemaUp(b) ? b.reserveUserId(0, "bob", idB) : sb; });
    ta.join();
    tb.join();
    CHECK_MSG(StoreStatus::OK == sa && StoreStatus::OK == sb, a.state() + " / " + b.state());
    CHECK(idA != idB && idA >= 100000 && idB >= 100000);
    CHECK(sql(url, "SELECT count(*) FROM gateway_schema_migrations") == std::to_string(embeddedMigrations().size()));
    CHECK(sql(url, "SELECT sha256 FROM gateway_schema_migrations WHERE version = 1") == embeddedMigrations().at(0).sha256);
    CHECK(sql(url, "SELECT name FROM gateway_schema_migrations WHERE version = 1") == "users");
    CHECK(a.state() == "ready");
    // the token is never stored: one 32-byte hash column, no token text column
    CHECK(sql(url, "SELECT count(*) FROM information_schema.columns WHERE table_name = 'users' AND column_name = 'token'") == "0");
    CHECK(sql(url, "SELECT data_type FROM information_schema.columns WHERE table_name = 'users' AND column_name = 'token_hash'") == "bytea");
}

// A notice of the server is a log line of its severity under the journal (libpq's raw text elsewhere), and an error of
// several lines is one journal entry.
TEST(pg_notices_and_errors_are_log_lines)
{
    const std::string url = freshDatabase("gw_notices");
    PgConn conn;
    std::string error;
    CHECK_MSG(conn.connect(url, 2000, error), error);
    pg::Result r;
    const auto statements = [&] {
        for (const char *sql : { "CREATE TABLE IF NOT EXISTS notes (id INT)", "CREATE TABLE IF NOT EXISTS notes (id INT)",
                 "DO $$ BEGIN RAISE WARNING 'low on space'; END $$" })
        {
            CHECK_MSG(pg::Exec::OK == conn.exec(sql, {}, 2000, r, error), error);
        }
        CHECK(pg::Exec::FAILED == conn.exec("SELECT 1 FROM missing", {}, 2000, r, error));
        frontLog(FrontLevel::WARN, "history: %s", error.c_str());
    };
    const std::string journal = gwtest::capturedStderr(true, statements);
    CHECK_MSG(journal == "<6>PostgreSQL: relation \"notes\" already exists, skipping\n<4>PostgreSQL: low on space\n"
        "<4>history: ERROR:  relation \"missing\" does not exist; LINE 1: SELECT 1 FROM missing\n", journal);
    const std::string plain = gwtest::capturedStderr(false, statements);
    CHECK_MSG(plain.rfind("NOTICE:  relation \"notes\" already exists, skipping\nNOTICE:  relation", 0) == 0 &&
        plain.find("\nWARNING:  low on space\n") != std::string::npos &&
        plain.find("does not exist\nLINE 1: SELECT 1 FROM missing\n") != std::string::npos, plain);
}

TEST(pg_users_round_trip)
{
    const std::string url = freshDatabase("gw_users");
    PgUserStore s(settingsFor(url));
    CHECK_MSG(gwtest::schemaUp(s), s.state());
    std::int64_t id = 0;
    CHECK(StoreStatus::OK == s.reserveUserId(0, "alice", id));
    CHECK(1000000 == id);
    const std::string t1 = hashOf("token-one");
    CHECK(StoreStatus::OK == s.insertUser(0, id, "alice", "pbkdf2$1000$AAAA$BBBB", t1));
    CHECK(sql(url, "SELECT octet_length(token_hash) FROM users WHERE user_id = 1000000") == "32");
    std::int64_t other = 0;
    CHECK(StoreStatus::CONFLICT == s.reserveUserId(1, "alice", other)); // taken: no id consumed
    CHECK(StoreStatus::OK == s.reserveUserId(1, "bob", other) && 1000001 == other);
    CHECK(StoreStatus::CONFLICT == s.insertUser(1, 1000002, "alice", "pbkdf2$1000$AAAA$BBBB", hashOf("x")));
    StoredUser u;
    CHECK(StoreStatus::OK == s.findByUsername(0, "alice", u));
    CHECK(1000000 == u.userId && u.username == "alice" && u.passwordHash == "pbkdf2$1000$AAAA$BBBB" && u.tokenHash == t1);
    CHECK(StoreStatus::NOT_FOUND == s.findByUsername(0, "nobody", u));
    CHECK(StoreStatus::OK == s.findByToken(1, t1, u) && 1000000 == u.userId);
    const std::string t2 = hashOf("token-two");
    CHECK(StoreStatus::OK == s.setToken(0, 1000000, t2));
    CHECK(StoreStatus::NOT_FOUND == s.findByToken(0, t1, u));
    CHECK(StoreStatus::OK == s.findByToken(0, t2, u));
    CHECK(StoreStatus::NOT_FOUND == s.clearToken(0, 1000000, t1)); // only the current token clears
    CHECK(StoreStatus::OK == s.clearToken(0, 1000000, t2));
    CHECK(StoreStatus::NOT_FOUND == s.findByToken(0, t2, u));
    CHECK(StoreStatus::OK == s.findByUsername(0, "alice", u) && !u.tokenHash);
    CHECK(StoreStatus::NOT_FOUND == s.setToken(0, 999999, t2));
    // the id the refused insert gave back goes first, then the sequence decides; an operator moving it is followed exactly
    sql(url, "SELECT setval('demo_user_seq', 1234560)");
    CHECK(StoreStatus::OK == s.reserveUserId(0, "carol", id) && 1000002 == id);
    CHECK(StoreStatus::OK == s.reserveUserId(0, "carol", id) && 1234561 == id);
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
    CHECK_MSG(gwtest::schemaUp(s), s.state());
    std::int64_t a = 0;
    std::int64_t b = 0;
    CHECK(StoreStatus::OK == s.reserveUserId(0, "alice", a) && StoreStatus::OK == s.reserveUserId(0, "alice", b));
    CHECK(1000000 == a && 1000001 == b); // both asked before either row was written
    CHECK(StoreStatus::OK == s.insertUser(0, a, "alice", "pbkdf2$1000$AAAA$BBBB", hashOf("a")));
    CHECK(StoreStatus::CONFLICT == s.insertUser(1, b, "alice", "pbkdf2$1000$AAAA$BBBB", hashOf("b")));
    for (int i = 0; i < 20; ++i)
    {
        std::int64_t id = 0;
        CHECK(StoreStatus::CONFLICT == s.reserveUserId(0, "alice", id)); // taken: the returned id stays returned
        CHECK_MSG(StoreStatus::OK == s.reserveUserId(i % 2, "bob", id) && b == id, std::to_string(id));
        s.returnUserId(id);
    }
    CHECK(sql(url, "SELECT last_value FROM demo_user_seq") == "1000001");
    std::int64_t id = 0;
    CHECK(StoreStatus::OK == s.reserveUserId(0, "bob", id) && b == id);
    CHECK(StoreStatus::OK == s.insertUser(0, id, "bob", "pbkdf2$1000$AAAA$BBBB", hashOf("c")));
    // an id that has a row is not free
    CHECK(StoreStatus::CONFLICT == s.insertUser(0, a, "carol", "pbkdf2$1000$AAAA$BBBB", hashOf("d")));
    CHECK(StoreStatus::OK == s.reserveUserId(0, "carol", id) && 1000002 == id);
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
    CHECK_MSG(gwtest::schemaUp(writer), writer.state());
    CHECK(StoreStatus::NOT_FOUND == writer.findByToken(0, hashOf("t"), u));
    CHECK(StoreStatus::NOT_FOUND == reader.findByToken(0, hashOf("t"), u)); // the same store, no restart
    CHECK(reader.state() == "ready");

    // an applied migration edited in the database (or a build carrying another file): refused, nothing applied
    sql(url, "UPDATE gateway_schema_migrations SET sha256 = 'not-the-file' WHERE version = 1");
    PgSettings quick = settingsFor(url);
    quick.retryMs = 20;
    auto refused = [&](const char *state) {
        PgUserStore other(quick);
        other.startSchema();
        CHECK_MSG(within([&] { return 0 == other.state().find("schema mismatch"); }), other.state());
        CHECK_MSG(0 == other.state().find(state), other.state());
        CHECK(StoreStatus::UNAVAILABLE == lookup(other));
        std::this_thread::sleep_for(std::chrono::milliseconds(200)); // ten retry intervals: it is not tried again
        CHECK_MSG(1 == other.connectAttempts(), std::to_string(other.connectAttempts()) + " tries of a mismatch");
        CHECK_MSG(0 == other.state().find(state), other.state());
    };
    refused("schema mismatch: version 1 (users) is recorded with sha256 not-the-file");
    sql(url, "UPDATE gateway_schema_migrations SET sha256 = '" + std::string(embeddedMigrations().at(0).sha256) +
        "' WHERE version = 1");
    // a database a newer build migrated
    sql(url, "INSERT INTO gateway_schema_migrations (version, name, sha256) VALUES (99, 'future', 'x')");
    refused("schema mismatch: version 99 is recorded but unknown to this build");
    PgUserStore older(settingsFor(url, false)); // verify-only refuses it too
    CHECK(StoreStatus::UNAVAILABLE == lookup(older));
    CHECK_MSG(older.state().find("schema mismatch: version 99") == 0, older.state());
}

// A database a newer build migrated: this one goes on only when every version it does not know says yes.
TEST(pg_newer_schema_only_with_its_answer)
{
    const std::string url = freshDatabase("gw_newer");
    {
        PgUserStore s(settingsFor(url));
        CHECK_MSG(gwtest::schemaUp(s), s.state());
    }
    CHECK(sql(url, "SELECT string_agg(older_builds, ',' ORDER BY version) FROM gateway_schema_migrations") == "no,no,no,no");
    const auto goesOn = [&](bool migrate) {
        PgSettings ps = settingsFor(url, migrate);
        ps.retryMs = 20;
        PgUserStore s(ps);
        if (migrate)
        {
            s.startSchema();
            CHECK(within([&] { return s.schemaReady() || 0 == s.state().find("schema mismatch"); }));
        }
        return StoreStatus::NOT_FOUND == lookup(s);
    };
    const auto both = [&] { return goesOn(true) && goesOn(false); };
    const auto neither = [&] { return !goesOn(true) && !goesOn(false); };
    sql(url, "INSERT INTO gateway_schema_migrations (version, name, sha256) VALUES (99, 'future', 'x')");
    CHECK_MSG(neither(), "a newer schema without an answer was taken");
    for (const char *answer : { "no", "", "maybe", "YES", "yes " })
    {
        sql(url, std::string("UPDATE gateway_schema_migrations SET older_builds = '") + answer + "' WHERE version = 99");
        CHECK_MSG(neither(), std::string("a newer schema was taken with the answer '") + answer + "'");
    }
    sql(url, "UPDATE gateway_schema_migrations SET older_builds = 'yes' WHERE version = 99");
    CHECK_MSG(both(), "a newer schema that says yes was refused");
    sql(url, "INSERT INTO gateway_schema_migrations (version, name, sha256, older_builds) VALUES (100, 'more', 'x', 'no')");
    CHECK_MSG(neither(), "one no among the newer versions was not enough");
    sql(url, "DELETE FROM gateway_schema_migrations WHERE version = 100");
    // a hole: nothing is applied below a newer version
    sql(url, "DELETE FROM gateway_schema_migrations WHERE version = 4");
    CHECK_MSG(neither() && sql(url, "SELECT count(*) FROM gateway_schema_migrations") == "4", "applied below a newer version");
    sql(url, "DELETE FROM gateway_schema_migrations WHERE version = 99");
    sql(url, "INSERT INTO gateway_schema_migrations (version, name, sha256, older_builds) VALUES (0, 'odd', 'x', 'yes')");
    CHECK_MSG(neither(), "an unknown version that is not newer was taken");
}

// A table from before the column has no answers; it gets the column with the next migration.
TEST(pg_schema_table_without_the_answer_column)
{
    const std::string url = freshDatabase("gw_no_column");
    const std::vector<Migration> first{ embeddedMigrations().front() };
    {
        PgUserStore s(settingsFor(url), first);
        CHECK_MSG(gwtest::schemaUp(s), s.state());
    }
    sql(url, "ALTER TABLE gateway_schema_migrations DROP COLUMN older_builds");
    {
        PgUserStore s(settingsFor(url));
        CHECK_MSG(gwtest::schemaUp(s), s.state());
    }
    CHECK(sql(url, "SELECT count(*) || ' ' || count(older_builds) FROM gateway_schema_migrations") == "4 3");
    // the build that knows the first one only: the others say no
    PgUserStore old(settingsFor(url, false), first);
    CHECK(StoreStatus::UNAVAILABLE == lookup(old));
    CHECK_MSG(0 == old.state().find("schema mismatch: version 4"), old.state());
}

// A call before the schema is there is refused at once and applies nothing; it does not even connect.
TEST(pg_calls_never_apply_the_schema)
{
    const std::string url = freshDatabase("gw_calls");
    PgUserStore s(settingsFor(url));
    CHECK(s.state() == "schema not applied yet");
    std::int64_t id = 0;
    for (int i = 0; i < 3; ++i)
    {
        CHECK(StoreStatus::UNAVAILABLE == lookup(s) && StoreStatus::UNAVAILABLE == s.reserveUserId(0, "alice", id));
    }
    CHECK(0 == s.connectAttempts());
    CHECK(sql(url, "SELECT to_regclass('users') IS NULL AND to_regclass('gateway_schema_migrations') IS NULL") == "t");
    CHECK_MSG(gwtest::schemaUp(s), s.state());
    CHECK(StoreStatus::OK == s.reserveUserId(0, "alice", id) && s.state() == "ready");
}

// A migration slower than the statement deadline of a call is applied in one try under its own.
TEST(pg_user_id_range)
{
    // a database of the range before, and the gateway of that build still running on it while a new one migrates
    const std::string url = freshDatabase("ids");
    const std::vector<Migration> before{ embeddedMigrations().at(0) };
    const auto started = [&](PgUserStore &s) {
        s.startSchema();
        CHECK(within([&] { return s.schemaReady(); }));
    };
    const auto add = [&](PgUserStore &s, const std::string &name) {
        std::int64_t id = 0;
        CHECK_MSG(StoreStatus::OK == s.reserveUserId(0, name, id), name);
        CHECK_MSG(StoreStatus::OK == s.insertUser(0, id, name, "pbkdf2$x", hashOf(name)), name);
        return id;
    };
    PgUserStore old(settingsFor(url), before);
    started(old);
    CHECK(100000 == add(old, "alice") && 100001 == add(old, "bob"));
    std::int64_t kept = 0; // taken before the change, written after it
    CHECK(StoreStatus::OK == old.reserveUserId(0, "carol", kept) && 100002 == kept);
    {
        PgUserStore s(settingsFor(url));
        started(s);
        CHECK(s.userIds() && 999'000'000 == s.userIds()->left() && 0 == s.userIds()->usedPercent());
        const std::int64_t first = add(s, "dave");
        CHECK_MSG(1'000'000 == first, std::to_string(first));
        CHECK(998'999'999 == s.userIds()->left());
        // the old one goes on: its open registration, a new one, and the login of users of either
        CHECK(StoreStatus::OK == old.insertUser(0, kept, "carol", "pbkdf2$x", hashOf("carol")));
        CHECK(1'000'001 == add(old, "erin"));
        CHECK(1'000'002 == add(s, "frank"));
        StoredUser u;
        for (PgUserStore *store : { &old, &s })
        {
            for (const auto &[name, id] : std::map<std::string, std::int64_t>{ { "alice", 100000 }, { "bob", 100001 },
                     { "carol", 100002 }, { "dave", 1'000'000 }, { "erin", 1'000'001 }, { "frank", 1'000'002 } })
            {
                CHECK_MSG(StoreStatus::OK == store->findByUsername(0, name, u) && id == u.userId, name);
            }
            CHECK(StoreStatus::OK == store->setToken(0, 100000, hashOf("new")));
        }
        // also over a new connection; only a restart makes the old build look at the schema again
        sql(url, "SELECT count(pg_terminate_backend(pid)) FROM pg_stat_activity WHERE datname = current_database() AND "
                 "pid <> pg_backend_pid()");
        CHECK(within([&] { return StoreStatus::OK == old.findByUsername(0, "erin", u); }));
        PgUserStore restarted(settingsFor(url), before);
        restarted.startSchema();
        CHECK(within([&] { return shows(restarted, "schema mismatch"); }));
        CHECK(StoreStatus::UNAVAILABLE == restarted.findByUsername(0, "alice", u));
        restarted.stopSchema(5000);
        s.stopSchema(5000);
    }
    old.stopSchema(5000);
    // 80 % of a small range: one line for each new percentage
    sql(url, "ALTER SEQUENCE demo_user_seq MAXVALUE 1000009");
    sql(url, "SELECT setval('demo_user_seq', 1000006)");
    const std::string log = stderrOf([&] {
        PgUserStore s(settingsFor(url));
        started(s);
        std::int64_t id = 0;
        CHECK(StoreStatus::OK == s.reserveUserId(0, "zoe", id) && 1000007 == id);
        CHECK(StoreStatus::OK == s.reserveUserId(0, "zoe", id) && StoreStatus::OK == s.reserveUserId(0, "zoe", id));
        CHECK(0 == s.userIds()->left());
        for (int i = 0; i < 3; ++i)
        {
            const StoreStatus st = s.reserveUserId(0, "zoe", id);
            CHECK_MSG(StoreStatus::NO_ID_LEFT == st, nameOf(st));
        }
        CHECK(StoreStatus::CONFLICT == s.reserveUserId(0, "alice", id));
        s.returnUserId(1000009); // one that is given back is used
        CHECK(StoreStatus::OK == s.reserveUserId(0, "zoe", id) && 1000009 == id);
        s.stopSchema(5000);
    });
    CHECK_MSG(3 == count(log, "of the user ids are given out") && 1 == count(log, "80% of the user ids"), log);
    CHECK_MSG(1 == count(log, "every user id is given out"), log);
}

TEST(pg_open_funding_is_taken_once)
{
    const std::string url = freshDatabase("funding");
    PgUserStore s(settingsFor(url));
    PgUserStore other(settingsFor(url));
    for (PgUserStore *store : { &s, &other })
    {
        store->startSchema();
        CHECK(within([&] { return store->schemaReady(); }));
    }
    std::int64_t id = 0;
    CHECK(StoreStatus::OK == s.reserveUserId(0, "alice", id));
    CHECK(StoreStatus::OK == s.insertUser(0, id, "alice", "pbkdf2$x", hashOf("alice")));
    StoredUser u;
    CHECK(StoreStatus::OK == s.findByUsername(0, "alice", u) && !u.openFunding);
    CHECK(StoreStatus::NOT_FOUND == s.noteFunding(0, id + 1, 1, FundingNote::OPEN));
    for (int round = 0; round < 50; ++round)
    {
        for (const std::int32_t asset : { 1, 2, 2 }) // noted twice is one
        {
            CHECK(StoreStatus::OK == s.noteFunding(0, id, asset, FundingNote::OPEN));
        }
        CHECK(StoreStatus::OK == other.findByUsername(0, "alice", u) && u.openFunding);
        std::vector<std::int32_t> here, there;
        StoreStatus thereStatus = StoreStatus::UNAVAILABLE;
        std::thread t([&] { thereStatus = other.takeOpenFunding(0, id, { 1, 2, 3 }, there); });
        const StoreStatus hereStatus = s.takeOpenFunding(0, id, { 1, 2, 3 }, here);
        t.join();
        CHECK(StoreStatus::OK == hereStatus && StoreStatus::OK == thereStatus);
        CHECK_MSG(2 == here.size() + there.size() && (here.empty() || there.empty()),
            "one deposit for two gateways: " + std::to_string(here.size()) + " and " + std::to_string(there.size()));
    }
    CHECK(StoreStatus::OK == s.findByUsername(0, "alice", u) && !u.openFunding);
    s.stopSchema(5000);
    other.stopSchema(5000);
}

// Taken is noted as sent in the same statement: a gateway that stops right after it leaves nothing that is open.
TEST(pg_taken_funding_stays_taken)
{
    const std::string url = freshDatabase("funding_stop");
    const std::vector<std::int32_t> all{ 1, 2, 3 };
    std::vector<std::int32_t> taken;
    std::int64_t id = 0;
    StoredUser u;
    {
        PgUserStore s(settingsFor(url));
        s.startSchema();
        CHECK(within([&] { return s.schemaReady(); }));
        CHECK(0 == s.sentFundingAtStart());
        CHECK(StoreStatus::OK == s.reserveUserId(0, "alice", id));
        CHECK(StoreStatus::OK == s.insertUser(0, id, "alice", "pbkdf2$x", hashOf("alice")));
        for (const std::int32_t asset : { 1, 2, 7 })
        {
            CHECK(StoreStatus::OK == s.noteFunding(0, id, asset, FundingNote::OPEN));
        }
        CHECK(StoreStatus::OK == s.takeOpenFunding(0, id, all, taken) && 2 == taken.size()); // 7 was not asked for
        CHECK(StoreStatus::OK == s.noteFunding(0, id, 7, FundingNote::NONE));
        s.stopSchema(5000);
    }
    PgUserStore next(settingsFor(url));
    next.startSchema();
    CHECK(within([&] { return next.schemaReady(); }));
    CHECK_MSG(StoreStatus::OK == next.findByUsername(0, "alice", u) && !u.openFunding, "a sent deposit is open after a stop");
    CHECK(StoreStatus::OK == next.takeOpenFunding(0, id, all, taken) && taken.empty());
    CHECK(2 == next.sentFundingAtStart());
    // surely not booked: open again; settled: gone
    CHECK(StoreStatus::OK == next.noteFunding(0, id, 1, FundingNote::OPEN));
    CHECK(StoreStatus::OK == next.noteFunding(0, id, 2, FundingNote::NONE));
    CHECK((StoreStatus::OK == next.takeOpenFunding(0, id, all, taken) && std::vector<std::int32_t>{ 1 } == taken));
    next.stopSchema(5000);
}

// A note that a deposit was sent has to outlive a crash of the server: a session of the store raises
// synchronous_commit when the database has it off.
TEST(pg_users_commits_are_durable)
{
    const std::string url = freshDatabase("users_durable");
    {
        PgUserStore s(settingsFor(url));
        CHECK_MSG(gwtest::schemaUp(s), s.state());
        s.stopSchema(5000);
    }
    sql(url, "ALTER DATABASE users_durable SET synchronous_commit = off");
    gwtest::seenCommits(url);
    sql(url, "INSERT INTO users (user_id, username, password_hash) VALUES (1, 'other', 'pbkdf2$x')");
    CHECK_MSG("off" == sql(url, gwtest::SEEN_COMMITS), "the setting of another session: " + sql(url, gwtest::SEEN_COMMITS));
    sql(url, "DELETE FROM seen_commits");
    PgUserStore s(settingsFor(url));
    CHECK_MSG(gwtest::schemaUp(s), s.state());
    std::int64_t id = 0;
    std::vector<std::int32_t> taken;
    CHECK(StoreStatus::OK == s.reserveUserId(0, "alice", id));
    CHECK(StoreStatus::OK == s.insertUser(0, id, "alice", "pbkdf2$x", hashOf("alice")));
    CHECK(StoreStatus::OK == s.noteFunding(0, id, 1, FundingNote::OPEN));
    CHECK(StoreStatus::OK == s.takeOpenFunding(1, id, { 1 }, taken) && 1 == taken.size());
    CHECK_MSG("on" == sql(url, gwtest::SEEN_COMMITS), "a users commit does not wait for the disk: " +
        sql(url, gwtest::SEEN_COMMITS));
    s.stopSchema(5000);
}

// An error text of the server can show a row; the log and the store's state get none of it.
TEST(pg_users_errors_name_nobody)
{
    std::string said;
    const std::string log = stderrOf([&] {
        const std::string url = freshDatabase("users_quiet");
        PgUserStore s(settingsFor(url));
        CHECK_MSG(gwtest::schemaUp(s), s.state());
        sql(url, "ALTER TABLE users ADD CONSTRAINT refuses CHECK (username <> 'mallory')");
        CHECK(StoreStatus::UNAVAILABLE == s.insertUser(0, 100, "mallory", "pbkdf2$x", hashOf("mallory")));
        said = s.state();
        s.stopSchema(5000);
        // a migration that meets rows it cannot take
        const std::string other = freshDatabase("users_quiet_schema");
        PgUserStore m(settingsFor(other), { Migration{ 1, "unique", "CREATE TABLE users (username TEXT);\n"
            "INSERT INTO users VALUES ('mallory'), ('mallory');\nCREATE UNIQUE INDEX one ON users (username);", "sha" } });
        m.startSchema();
        CHECK_MSG(within([&] { return shows(m, "migration failed"); }), m.state());
        said += m.state();
        m.stopSchema(5000);
    });
    CHECK_MSG(std::string::npos != said.find("violates check constraint") &&
        std::string::npos != said.find("could not create unique index"), said);
    CHECK_MSG(std::string::npos == (log + said).find("mallory"), "a user's name in " + log + said);
}

TEST(pg_migration_has_its_own_deadline)
{
    const std::string url = freshDatabase("gw_slow");
    const std::string slow = slowMigration("1.5");
    PgUserStore s(settingsFor(url, true, 1, 500), { Migration{ 1, "slow", slow.c_str(), "sha-of-slow" } });
    const auto t0 = std::chrono::steady_clock::now();
    s.startSchema();
    CHECK(std::chrono::steady_clock::now() - t0 < std::chrono::milliseconds(200)); // the start does not wait
    CHECK(StoreStatus::UNAVAILABLE == lookup(s));
    CHECK_MSG(gwtest::schemaUp(s), s.state());
    CHECK(StoreStatus::NOT_FOUND == lookup(s));
    CHECK(sql(url, "SELECT count(*) FROM pg_tables WHERE tablename IN ('users', 'late_b')") == "2");
}

// Two gateways while the migration runs: one applies it, the other waits for it and verifies.
TEST(pg_two_gateways_one_applies)
{
    const std::string url = freshDatabase("gw_two");
    const std::string slow = slowMigration("1");
    PgSettings ps = settingsFor(url);
    ps.retryMs = 50;
    const std::vector<Migration> migrations{ Migration{ 1, "slow", slow.c_str(), "sha-of-slow" } };
    PgUserStore a(ps, migrations);
    PgUserStore b(ps, migrations);
    a.startSchema();
    b.startSchema();
    CHECK_MSG(within([&] { return shows(a, "another session is applying the schema") ||
        shows(b, "another session is applying the schema"); }), a.state() + " / " + b.state());
    CHECK_MSG(gwtest::schemaUp(a) && gwtest::schemaUp(b), a.state() + " / " + b.state());
    CHECK(StoreStatus::NOT_FOUND == lookup(a) && StoreStatus::NOT_FOUND == lookup(b));
    CHECK(sql(url, "SELECT count(*) FROM gateway_schema_migrations") == "1");
}

// A migration past its deadline: every call is refused, nothing of it stays, and the thread applies it whole later.
TEST(pg_migration_past_deadline_rolled_back_and_retried)
{
    const std::string url = freshDatabase("gw_late");
    // the record table alone, held by another session: the migration creates its sequence and table, then waits here
    sql(url, "CREATE TABLE gateway_schema_migrations (version INT PRIMARY KEY, name TEXT NOT NULL, sha256 TEXT NOT NULL, "
        "applied_at TIMESTAMPTZ NOT NULL DEFAULT now(), older_builds TEXT)");
    PGconn *locker = PQconnectdb(url.c_str());
    PGresult *r = PQexec(locker, "SET application_name = 'locker'; BEGIN; LOCK TABLE gateway_schema_migrations IN SHARE MODE");
    CHECK_MSG(PGRES_COMMAND_OK == PQresultStatus(r), PQresultErrorMessage(r));
    PQclear(r);
    PgSettings ps = settingsFor(url, true, 1, 5000);
    ps.schemaTimeoutMs = 500;
    ps.retryMs = 300;
    PgUserStore s(ps);
    s.startSchema();
    CHECK_MSG(within([&] { return shows(s, "retrying: migration failed: "); }), s.state());
    CHECK(StoreStatus::UNAVAILABLE == lookup(s));
    CHECK(sql(url, "SELECT count(*) FROM gateway_schema_migrations") == "0");
    CHECK(sql(url, "SELECT to_regclass('users') IS NULL AND to_regclass('demo_user_seq') IS NULL") == "t");
    PQclear(PQexec(locker, "COMMIT"));
    PQfinish(locker);
    CHECK_MSG(gwtest::schemaUp(s), s.state());
    CHECK(s.state() == "ready" && StoreStatus::NOT_FOUND == lookup(s));
    CHECK(sql(url, "SELECT count(*) FROM gateway_schema_migrations") == std::to_string(embeddedMigrations().size()));
    CHECK(sql(url, "SELECT to_regclass('users') IS NOT NULL AND to_regclass('demo_user_seq') IS NOT NULL") == "t");
}

// The client leaves at its deadline while no single statement is over the server's: the server may still commit. Then
// the migration is there whole and recorded, and it is verified instead of applied again.
TEST(pg_migration_committed_after_deadline_is_not_applied_twice)
{
    const std::string url = freshDatabase("gw_late_commit");
    const std::string slow = "SELECT pg_sleep(1.3);\n" + slowMigration("1.3");
    PgSettings ps = settingsFor(url);
    ps.schemaTimeoutMs = 2000;
    ps.retryMs = 100;
    PgUserStore s(ps, { Migration{ 1, "slow", slow.c_str(), "sha-of-slow" } });
    s.startSchema();
    CHECK_MSG(within([&] { return shows(s, "retrying: migration failed: statement deadline (2000 ms) passed") ||
        shows(s, "retrying: schema lock"); }), s.state());
    CHECK_MSG(gwtest::schemaUp(s), s.state());
    CHECK(sql(url, "SELECT count(*) FROM gateway_schema_migrations") == "1");
    CHECK(sql(url, "SELECT count(*) FROM pg_tables WHERE tablename IN ('users', 'late_b')") == "2");
}

// The server ends the schema session, and its advisory lock, by its own keepalives when the client's host is gone.
TEST(pg_schema_session_has_server_keepalives)
{
    const std::string url = freshDatabase("gw_keepalive");
    PgUserStore s(settingsFor(url), { Migration{ 1, "keepalive", "CREATE TABLE seen AS SELECT "
        "current_setting('tcp_keepalives_idle') || ' ' || current_setting('tcp_keepalives_interval') || ' ' || "
        "current_setting('tcp_keepalives_count') AS v;", "sha-of-keepalive" } });
    s.startSchema();
    CHECK_MSG(gwtest::schemaUp(s), s.state());
    CHECK_MSG(sql(url, "SELECT v FROM seen") == "30 10 3", sql(url, "SELECT v FROM seen"));
}

// No database at the start: one WARN per cause however many tries, the last error in the state, and ready once it is
// there.
TEST(pg_schema_waits_for_the_database)
{
    const std::string url = freshDatabase("gw_absent");
    const std::string admin = env("GW_TEST_PG_ADMIN_URL");
    sql(admin, "DROP DATABASE gw_absent");
    PgSettings ps = settingsFor(url);
    ps.retryMs = 50;
    PgUserStore s(ps);
    const std::string log = stderrOf([&] {
        s.startSchema();
        CHECK(within([&] { return s.connectAttempts() >= 6; }));
        CHECK_MSG(shows(s, "schema not applied, retrying: connect failed: ") && shows(s, "gw_absent"), s.state());
        CHECK(StoreStatus::UNAVAILABLE == lookup(s));
        sql(admin, "CREATE DATABASE gw_absent ALLOW_CONNECTIONS false"); // another cause of the same step
        CHECK_MSG(within([&] { return shows(s, "not currently accepting connections"); }), s.state());
        const auto tries = s.connectAttempts();
        CHECK(within([&] { return s.connectAttempts() >= tries + 5; }));
        sql(admin, "ALTER DATABASE gw_absent ALLOW_CONNECTIONS true");
        CHECK_MSG(gwtest::schemaUp(s), s.state());
        CHECK(s.stopSchema(5000)); // its last line is written
    });
    CHECK_MSG(2 == count(log, "retrying every 50 ms: connect failed"), log);
    CHECK_MSG(1 == count(log, "does not exist") && 1 == count(log, "not currently accepting connections"), log);
    CHECK_MSG(1 == count(log, "schema ready"), log);
    CHECK(StoreStatus::NOT_FOUND == lookup(s) && s.state() == "ready");
}

// The process ends in time while a migration with a long deadline is waiting.
TEST(pg_schema_stop_is_bounded)
{
    const std::string url = freshDatabase("gw_stop");
    const std::string slow = slowMigration("20");
    PgUserStore s(settingsFor(url), { Migration{ 1, "slow", slow.c_str(), "sha-of-slow" } }); // 600 s for a migration
    s.startSchema();
    CHECK(answers(url, "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND state = 'active' AND "
        "query LIKE '%pg_sleep(20)%' AND pid <> pg_backend_pid()", "1"));
    const auto t0 = std::chrono::steady_clock::now();
    CHECK(s.stopSchema(5000));
    CHECK(std::chrono::steady_clock::now() - t0 < std::chrono::milliseconds(2000));
    CHECK(!s.schemaReady());
    sql(url, "SELECT count(pg_terminate_backend(pid)) FROM pg_stat_activity WHERE datname = current_database() AND "
        "pid <> pg_backend_pid()");
}

TEST(pg_unreachable_is_bounded)
{
    // nothing listens: refused at once
    PgUserStore closed(settingsFor("postgresql://gw@127.0.0.1:1/gw", false, 1, 500));
    StoredUser u;
    auto t0 = std::chrono::steady_clock::now();
    CHECK(StoreStatus::UNAVAILABLE == closed.findByToken(0, hashOf("t"), u));
    CHECK(std::chrono::steady_clock::now() - t0 < std::chrono::milliseconds(1500));
    CHECK_MSG(closed.state().find("connect failed") == 0, closed.state());

    // a frozen server: the statement deadline bounds the wait, then the connection is replaced
    const std::string url = freshDatabase("gw_frozen");
    PgUserStore setup(settingsFor(url, true, 1, 10'000)); // the schema under a normal deadline
    CHECK_MSG(gwtest::schemaUp(setup), setup.state());
    PgUserStore s(settingsFor(url, false, 1, 500));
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
    PgUserStore setup(settingsFor(url, true, 1, 10'000)); // the schema under a normal deadline
    CHECK_MSG(gwtest::schemaUp(setup), setup.state());
    PgSettings ps = settingsFor(url, false, 1, 500);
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
