// Registrations with the user record (UserRecorder.h) against a real PostgreSQL (tests/pg/pg_it.py): the process killed
// at every step, a disk that fails, a database that goes away in between, and rows that were there before.
//
// env as PgStoreTest.cpp; GW_TEST_SMALL_DIR: a directory on a file system of some 100 KB, for a full disk
// (pg_it.py --small-disk).
#include <atomic>
#include <cerrno>
#include <chrono>
#include <condition_variable>
#include <functional>
#include <map>
#include <mutex>
#include <optional>
#include <string>
#include <thread>

#include <csignal>
#include <sys/wait.h>
#include <unistd.h>

#include "CapturedStderr.h"
#include "Check.h"
#include "PgTestSupport.h"
#include "RecordReader.h"
#include "gateway/common/Crypto.h"
#include "gateway/common/PgUserStore.h"
#include "gateway/common/UserRecorder.h"

using namespace openexchange::gateway;
using gwtest::freshDatabase;
using gwtest::ReaderKey;
using gwtest::readRecords;
using gwtest::sql;
using gwtest::TempDir;

namespace {

bool within(const std::function<bool()> &ok)
{
    const auto until = std::chrono::steady_clock::now() + std::chrono::seconds(20);
    while (!ok())
    {
        if (std::chrono::steady_clock::now() > until)
        {
            return false;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    return true;
}

PgSettings pgFor(const std::string &url)
{
    PgSettings s;
    s.url = url;
    s.workers = 1;
    s.statementTimeoutMs = 500;
    s.retryMs = 50;
    s.migrate = true;
    return s;
}

std::string migrated(const char *name)
{
    const std::string url = freshDatabase(name);
    PgUserStore store(pgFor(url));
    store.startSchema();
    CHECK(within([&] { return store.schemaReady(); }));
    store.stopSchema(5000);
    return url;
}

UserRecorderSettings settingsFor(const std::string &url, const std::string &dir, const ReaderKey &key)
{
    UserRecorderSettings s;
    s.pg = pgFor(url);
    s.dir = dir;
    std::string error;
    s.seal = RecordSeal::parse(key.base64, error);
    CHECK_MSG(nullptr != s.seal, error);
    return s;
}

struct Running
{
    UserRecorder r;
    explicit Running(UserRecorderSettings s, UserRecordFile::Io io = UserRecordFile::systemIo(), std::int64_t genesis = 7) :
        r(std::move(s), [] { return true; }, [genesis] { return genesis; }, std::move(io))
    {
        r.start();
    }
    bool ready()
    {
        return within([&] { return r.view().ok; });
    }
    RegisterStatus add(std::int64_t id, const std::string &name)
    {
        std::mutex m;
        std::condition_variable cv;
        std::optional<RegisterStatus> got;
        CHECK(r.registerUser(NewUser{ id, name, "pbkdf2$" + name, std::string(crypto::view(crypto::sha256(name))) },
            [&](RegisterStatus s) {
                std::lock_guard<std::mutex> l(m);
                got = s;
                cv.notify_all();
            }));
        std::unique_lock<std::mutex> l(m);
        CHECK(cv.wait_for(l, std::chrono::seconds(20), [&] { return got.has_value(); }));
        return *got;
    }
};

const char *const ROWS = "SELECT coalesce(string_agg(user_id || ':' || username || ':' || password_hash, ',' ORDER BY user_id), '')"
                         " FROM users";

// Every row is in the newest file as it is in the table, no record is without a row, none is pending.
void whole(const std::string &url, const TempDir &dir, const ReaderKey &key)
{
    const auto f = readRecords(dir.files().back(), key);
    CHECK_MSG(f.problem.empty(), f.problem);
    std::map<long long, std::string> users;
    for (const auto &u : f.of('U'))
    {
        const std::string line = u.str("userId") + ":" + u.str("username") + ":" + u.str("passwordHash");
        const auto at = users.emplace(std::stoll(u.str("userId")), line).first;
        CHECK_MSG(line == at->second, "two records of one user differ");
    }
    std::string all;
    for (const auto &u : users)
    {
        all += (all.empty() ? "" : ",") + u.second;
    }
    const std::string rows = sql(url, ROWS);
    CHECK_MSG(rows == all, "the table has [" + rows.substr(0, 300) + "], the record [" + all.substr(0, 300) + "]");
    CHECK("0" == sql(url, "SELECT count(*) FROM users WHERE pending OR recorded_in IS DISTINCT FROM '" +
        f.records[0].str("file") + "'"));
}

}

TEST(record_registration_and_day_record)
{
    const std::string url = migrated("rec_plain");
    TempDir dir;
    ReaderKey key;
    {
        Running run(settingsFor(url, dir.path, key));
        CHECK_MSG(run.ready(), run.r.view().state);
        CHECK(RegisterStatus::DONE == run.add(100, "alice"));
        const auto before = run.r.view().records;
        CHECK(RegisterStatus::CONFLICT == run.add(101, "alice"));
        CHECK(RegisterStatus::ID_TAKEN == run.add(100, "bob"));
        CHECK_MSG(before == run.r.view().records, "a registration that made no row was recorded");
        CHECK(RegisterStatus::DONE == run.add(102, "carol"));
        CHECK(std::string::npos != run.r.healthJson().find("\"ok\":true"));
        CHECK(std::string::npos != run.r.metrics("gateway_").find("gateway_user_record_ok 1\n"));
        CHECK(run.r.view().lastSyncUs > 0 && 0 == run.r.view().failures);
    }
    whole(url, dir, key);
    // the created time is the row's
    const auto users = readRecords(dir.files()[0], key).of('U');
    CHECK(users[0].str("createdAtUs") == sql(url, "SELECT (extract(epoch FROM created_at) * 1000000)::bigint FROM users "
        "WHERE user_id = 100"));
    auto s = settingsFor(url, dir.path, key);
    s.dayMs = 50;
    Running run(std::move(s));
    CHECK(within([&] { return run.r.view().records >= 6; }));
    CHECK(run.r.stop(5000));
    const auto days = readRecords(dir.files()[0], key).of('D');
    CHECK(days.size() >= 3 && "2" == days.back().str("rows") && "102" == days.back().str("highestUserId"));
}

// The process is killed at each step of a registration. Nobody was told of an account before its record was on the disk,
// and the next start brings table and record to the same users.
TEST(record_killed_at_every_step)
{
    int n = 0;
    for (const std::string point : { "reserved", "inserted", "half", "written", "synced", "committed", "marked" })
    {
        const std::string url = migrated(("rec_kill_" + std::to_string(n++)).c_str());
        TempDir dir;
        ReaderKey key;
        int answered[2];
        CHECK(0 == ::pipe(answered));
        const pid_t child = ::fork();
        if (0 == child)
        {
            std::atomic<bool> armed{ false };
            auto io = UserRecordFile::systemIo();
            const auto real = io;
            io.at = [&](const char *p) {
                if (armed.load() && point == p)
                {
                    ::kill(::getpid(), SIGKILL);
                }
            };
            io.write = [&](int fd, const std::string &b, std::uint64_t at) {
                if (armed.load() && "half" == point && at > 8)
                {
                    real.write(fd, b.substr(0, b.size() / 2), at);
                    ::kill(::getpid(), SIGKILL);
                }
                return real.write(fd, b, at);
            };
            UserRecorder r(settingsFor(url, dir.path, key), [] { return true; }, [] { return std::int64_t{ 7 }; }, io);
            r.start();
            within([&] { return r.view().ok && r.view().records > 0; });
            armed.store(true);
            r.registerUser(NewUser{ 100, "alice", "pbkdf2$alice", std::string(32, 'x') }, [&](RegisterStatus) {
                (void)!::write(answered[1], "x", 1);
            });
            std::this_thread::sleep_for(std::chrono::seconds(20));
            ::_exit(9);
        }
        ::close(answered[1]);
        int status = 0;
        CHECK(child == ::waitpid(child, &status, 0));
        CHECK_MSG(WIFSIGNALED(status) && SIGKILL == WTERMSIG(status), point + ": the child was not killed at its step");
        char c = 0;
        CHECK_MSG(0 == ::read(answered[0], &c, 1), point + ": answered before the end");
        ::close(answered[0]);
        const bool row = "reserved" != point;
        CHECK_MSG(sql(url, "SELECT count(*) FROM users") == (row ? "1" : "0"), point);
        CHECK_MSG(sql(url, "SELECT count(*) FROM users WHERE pending") == (row && "marked" != point ? "1" : "0"), point);
        // a record on the disk always has its row
        const auto f = readRecords(dir.files()[0], key);
        CHECK_MSG(f.problem.empty() && f.of('U').size() == ("committed" == point || "marked" == point ? 1u : 0u), point);
        {
            Running run(settingsFor(url, dir.path, key));
            CHECK_MSG(run.ready(), point + ": " + run.r.view().state);
            CHECK(run.add(101, "alice") == (row ? RegisterStatus::CONFLICT : RegisterStatus::DONE));
            CHECK(RegisterStatus::DONE == run.add(102, "bob"));
        }
        CHECK(1 == dir.files().size());
        whole(url, dir, key);
    }
}

// What a load of the users does (docs/user-record.md): the file's users into an empty table, and with them what the
// database now knows of the file.
void loadUsers(const std::string &url, const std::string &path, const ReaderKey &key)
{
    const auto f = readRecords(path, key);
    CHECK_MSG(f.problem.empty(), f.problem);
    std::string script = "BEGIN;";
    for (const auto &u : f.of('U'))
    {
        script += "INSERT INTO users (user_id, username, password_hash) VALUES (" + u.str("userId") + ", '" +
            u.str("username") + "', '" + u.str("passwordHash") + "') ON CONFLICT DO NOTHING;";
    }
    sql(url, script + "INSERT INTO user_record_files (file, users) VALUES ('" + f.records[0].str("file") + "', " +
        std::to_string(f.of('U').size()) + ") ON CONFLICT (file) DO UPDATE SET users = EXCLUDED.users, writing = '{}'; COMMIT");
}

// Nobody is registered, the reason says what to do, and nothing reached the file or the table.
void refuses(Running &run, const std::string &url, const TempDir &dir)
{
    const std::string before = sql(url, ROWS);
    const auto files = dir.files();
    const std::string newest = gwtest::readFile(files.back());
    CHECK_MSG(within([&] { return std::string::npos != run.r.view().state.find("users are loaded from the record"); }),
        "registration open beside a copy with users the table lacks: " + run.r.view().state);
    CHECK_MSG(RegisterStatus::NO_ACCOUNT == run.add(100, "mallory"), "a lost user's id was given again");
    CHECK_MSG(RegisterStatus::NO_ACCOUNT == run.add(900, "alice"), "a lost user's name was given again");
    CHECK(!run.r.view().ok && std::string::npos != run.r.metrics("gateway_").find("gateway_user_record_ok 0\n"));
    CHECK(before == sql(url, ROWS));
    CHECK_MSG(files == dir.files() && newest == gwtest::readFile(files.back()), "the record was changed");
}

// The database's host is lost and its database comes back empty; the file is whole.
TEST(record_empty_table_beside_a_full_copy)
{
    TempDir dir;
    ReaderKey key;
    {
        Running run(settingsFor(migrated("rec_lost"), dir.path, key));
        CHECK_MSG(run.ready(), run.r.view().state);
        CHECK(RegisterStatus::DONE == run.add(100, "alice"));
        CHECK(RegisterStatus::DONE == run.add(101, "bob"));
    }
    const std::string url = migrated("rec_new");
    {
        Running run(settingsFor(url, dir.path, key));
        refuses(run, url, dir);
        // a table that only looks filled
        sql(url, "INSERT INTO users (user_id, username, password_hash) VALUES (500, 'eve', 'pbkdf2$eve')");
        std::this_thread::sleep_for(std::chrono::milliseconds(300));
        CHECK_MSG(!run.r.view().ok, "one row of somebody else opened it");
        sql(url, "DELETE FROM users");
        loadUsers(url, dir.files().back(), key); // no restart
        CHECK_MSG(run.ready(), "after the load: " + run.r.view().state);
        CHECK(RegisterStatus::CONFLICT == run.add(102, "alice"));
        CHECK(RegisterStatus::ID_TAKEN == run.add(100, "carol"));
        CHECK(RegisterStatus::DONE == run.add(102, "carol"));
    }
    whole(url, dir, key);
    Running again(settingsFor(url, dir.path, key));
    CHECK_MSG(again.ready(), "a start after the load: " + again.r.view().state);
}

// The database is put back from an older backup, with and without the gateway running: it lacks the users since then.
TEST(record_older_table_beside_a_full_copy)
{
    TempDir dir;
    ReaderKey key;
    const std::string url = migrated("rec_part");
    const std::string admin = gwtest::env("GW_TEST_PG_ADMIN_URL");
    {
        Running run(settingsFor(url, dir.path, key));
        CHECK_MSG(run.ready(), run.r.view().state);
        CHECK(RegisterStatus::DONE == run.add(99, "zoe"));
        CHECK(run.r.stop(5000));
    }
    sql(admin, "DROP DATABASE IF EXISTS rec_part_backup");
    sql(admin, "CREATE DATABASE rec_part_backup TEMPLATE rec_part");
    {
        Running run(settingsFor(url, dir.path, key));
        CHECK_MSG(run.ready(), run.r.view().state);
        CHECK(RegisterStatus::DONE == run.add(100, "alice")); // one: as many as a registration that was killed leaves
        sql(admin, "ALTER DATABASE rec_part ALLOW_CONNECTIONS false");
        sql(admin, "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = 'rec_part'");
        CHECK(within([&] { return "0" == sql(admin, "SELECT count(*) FROM pg_stat_activity WHERE datname = 'rec_part'"); }));
        sql(admin, "ALTER DATABASE rec_part RENAME TO rec_part_gone");
        sql(admin, "ALTER DATABASE rec_part_backup RENAME TO rec_part");
        CHECK(RegisterStatus::DONE != run.add(101, "bob")); // meets the closed connection at the latest here
        refuses(run, url, dir);
        CHECK(run.r.stop(5000));
    }
    {
        Running run(settingsFor(url, dir.path, key));
        refuses(run, url, dir);
        sql(url, "DELETE FROM users");
        loadUsers(url, dir.files().back(), key);
        CHECK_MSG(run.ready(), "after the load: " + run.r.view().state);
    }
    whole(url, dir, key);
    sql(admin, "DROP DATABASE IF EXISTS rec_part_gone");
}

// The certificate was changed: the newest file is for the key before, and its users count all the same.
TEST(record_new_key_beside_a_table_that_lacks_users)
{
    TempDir dir;
    ReaderKey key;
    ReaderKey next;
    const std::string url = migrated("rec_key");
    const std::string admin = gwtest::env("GW_TEST_PG_ADMIN_URL");
    {
        Running run(settingsFor(url, dir.path, key));
        CHECK_MSG(run.ready(), run.r.view().state);
        CHECK(RegisterStatus::DONE == run.add(100, "alice"));
        CHECK(run.r.stop(5000));
    }
    sql(admin, "DROP DATABASE IF EXISTS rec_key_older");
    sql(admin, "CREATE DATABASE rec_key_older TEMPLATE rec_key");
    {
        Running run(settingsFor(url, dir.path, key));
        CHECK_MSG(run.ready(), run.r.view().state);
        CHECK(RegisterStatus::DONE == run.add(101, "bob"));
        CHECK(run.r.stop(5000));
    }
    const std::string old = dir.files().back();
    std::string older = url;
    older.replace(older.rfind("rec_key"), 7, "rec_key_older");
    for (const std::string &lacks : { older, migrated("rec_key_new") })
    {
        Running run(settingsFor(lacks, dir.path, next));
        refuses(run, lacks, dir);
    }
    {
        const std::string empty = migrated("rec_key_loaded");
        TempDir copy;
        const std::string there = copy.path + old.substr(old.rfind('/'));
        gwtest::writeFile(there, gwtest::readFile(old));
        Running run(settingsFor(empty, copy.path, next));
        refuses(run, empty, copy);
        loadUsers(empty, there, key); // no restart
        CHECK_MSG(run.ready(), "after the load: " + run.r.view().state);
        CHECK(RegisterStatus::CONFLICT == run.add(102, "alice"));
        CHECK(RegisterStatus::DONE == run.add(102, "carol"));
        CHECK(run.r.stop(5000));
        CHECK(2 == copy.files().size());
        whole(empty, copy, next);
    }
    // the table that has them all goes on with a new file
    {
        Running run(settingsFor(url, dir.path, next));
        CHECK_MSG(run.ready(), run.r.view().state);
        CHECK(RegisterStatus::DONE == run.add(102, "carol"));
        CHECK(within([&] { return run.r.view().records >= 4; })); // three users and the day record
        CHECK(run.r.stop(5000));
    }
    CHECK(2 == dir.files().size());
    whole(url, dir, next);
    // the day record says that the new file has every user: a load of it alone is enough
    const std::string last = migrated("rec_key_last");
    loadUsers(last, dir.files().back(), next);
    Running run(settingsFor(last, dir.path, next));
    CHECK_MSG(run.ready(), "after a load of the newest file: " + run.r.view().state);
}

// The newest file is damaged: what is left of it still says that there were users.
TEST(record_damaged_file_beside_an_empty_table)
{
    TempDir dir;
    ReaderKey key;
    const std::string url = migrated("rec_dam");
    {
        Running run(settingsFor(url, dir.path, key));
        CHECK_MSG(run.ready(), run.r.view().state);
        CHECK(RegisterStatus::DONE == run.add(100, "alice"));
        CHECK(RegisterStatus::DONE == run.add(101, "bob"));
        CHECK(run.r.stop(5000));
    }
    const std::string path = dir.files()[0];
    const std::string name = path.substr(path.rfind('/'));
    const std::string good = gwtest::readFile(path);
    const auto records = readRecords(path, key).records;
    int n = 0;
    // a byte of a user, the length of the first record behind the head, a byte of the head, no byte at all
    for (const std::size_t at : { records[2].at + 60, records[1].at + 2, records[0].at + 20, std::size_t{ 0 } })
    {
        std::string bad = good;
        bad[at] = static_cast<char>(bad[at] ^ 1);
        const std::string empty = migrated(("rec_dam_" + std::to_string(n++)).c_str());
        TempDir d;
        gwtest::writeFile(d.path + name, 0 == at ? std::string() : bad);
        {
            Running run(settingsFor(empty, d.path, key));
            refuses(run, empty, d);
            // a whole copy of the file is loaded from somewhere else
            loadUsers(empty, path, key);
            CHECK_MSG(run.ready(), "after the load: " + run.r.view().state);
            CHECK(RegisterStatus::CONFLICT == run.add(102, "alice"));
            CHECK(RegisterStatus::DONE == run.add(102, "carol"));
        }
        CHECK(2 == d.files().size());
        whole(empty, d, key);
    }
    // the table that has them all goes on beside it
    std::string bad = good;
    bad[records[2].at + 60] = static_cast<char>(bad[records[2].at + 60] ^ 1);
    {
        TempDir d;
        gwtest::writeFile(d.path + name, bad);
        Running run(settingsFor(url, d.path, key));
        CHECK_MSG(run.ready(), run.r.view().state);
        CHECK(RegisterStatus::DONE == run.add(103, "dave"));
        CHECK(run.r.stop(5000));
        whole(url, d, key);
    }
    // nothing can be loaded: a person who accepts that takes the file away, and the gateway needs no restart
    const std::string empty = migrated("rec_dam_away");
    TempDir d;
    gwtest::writeFile(d.path + name, bad);
    Running run(settingsFor(empty, d.path, key));
    refuses(run, empty, d);
    CHECK(0 == ::unlink((d.path + name).c_str()));
    CHECK_MSG(run.ready(), "after the file was taken away: " + run.r.view().state);
}

TEST(record_killed_inside_a_fill)
{
    const std::string url = migrated("rec_fill_kill");
    sql(url, "INSERT INTO users (user_id, username, password_hash) SELECT i, 'user_' || i, 'pbkdf2$' || i FROM "
             "generate_series(1, 450) i");
    TempDir dir;
    ReaderKey key;
    const pid_t child = ::fork();
    if (0 == child)
    {
        int batches = 0;
        auto io = UserRecordFile::systemIo();
        io.at = [&](const char *p) {
            if (std::string("filled") == p && 2 == ++batches)
            {
                ::kill(::getpid(), SIGKILL);
            }
        };
        UserRecorder r(settingsFor(url, dir.path, key), [] { return true; }, [] { return std::int64_t{ 7 }; }, io);
        r.start();
        std::this_thread::sleep_for(std::chrono::seconds(20));
        ::_exit(9);
    }
    int status = 0;
    CHECK(child == ::waitpid(child, &status, 0) && WIFSIGNALED(status));
    CHECK("200" == sql(url, "SELECT count(*) FROM users WHERE recorded_in IS NOT NULL"));
    CHECK(400 == readRecords(dir.files()[0], key).of('U').size());
    {
        Running run(settingsFor(url, dir.path, key));
        CHECK(run.ready() && within([&] { return run.r.view().records >= 651; }));
    }
    whole(url, dir, key);
    CHECK("450" == readRecords(dir.files()[0], key).of('D').back().str("rows"));
    // another genesis (or a lost file): every row goes into a new one
    {
        Running run(settingsFor(url, dir.path, key), UserRecordFile::systemIo(), 8);
        CHECK(run.ready());
    }
    CHECK(2 == dir.files().size());
    whole(url, dir, key);
}

// A table larger than one statement looks at: every row is written once, registrations go on in between, and the day
// record counts all of them, also one whose id lies behind the count.
TEST(record_walks_the_table_in_steps)
{
    const std::string url = migrated("rec_steps");
    sql(url, "INSERT INTO users (user_id, username, password_hash) SELECT 3 * i, 'user_' || i, 'pbkdf2$' || i FROM "
             "generate_series(1, 450) i");
    TempDir dir;
    ReaderKey key;
    auto s = settingsFor(url, dir.path, key);
    s.step = 40;
    s.batch = 30;
    s.dayMs = 1;
    {
        Running run(std::move(s));
        for (int i = 0; i < 100; ++i) // while it fills and while it counts, behind and before where it stands
        {
            CHECK(RegisterStatus::DONE == run.add(3 * i + 1, "low_" + std::to_string(i)));
            CHECK(RegisterStatus::DONE == run.add(2000 + i, "high_" + std::to_string(i)));
        }
        CHECK(run.ready());
        CHECK(within([&] {
            const auto days = readRecords(dir.files()[0], key).of('D');
            return !days.empty() && "650" == days.back().str("rows") && "2099" == days.back().str("highestUserId");
        }));
        CHECK(run.r.stop(5000));
    }
    whole(url, dir, key);
    const auto f = readRecords(dir.files()[0], key);
    CHECK_MSG(650 == f.of('U').size(), std::to_string(f.of('U').size()) + " records of 650 rows");
    std::int64_t before = 0;
    for (const auto &d : f.of('D')) // no count is above what there was, and none goes back
    {
        const std::int64_t rows = std::stoll(d.str("rows"));
        CHECK_MSG(rows >= before && rows <= 650, d.str("rows"));
        before = rows;
    }
}

TEST(record_disk_fails)
{
    const std::string url = migrated("rec_disk");
    TempDir dir;
    ReaderKey key;
    std::atomic<bool> full{ false };
    std::atomic<bool> noSync{ false };
    std::atomic<bool> noCut{ false };
    auto io = UserRecordFile::systemIo();
    const auto real = io;
    io.reserve = [&](int fd, std::uint64_t at, std::uint64_t n) {
        errno = ENOSPC;
        return !full.load() && real.reserve(fd, at, n);
    };
    io.sync = [&](int fd) {
        errno = EIO;
        return !noSync.load() && real.sync(fd);
    };
    io.cut = [&](int fd, std::uint64_t n) { return !noCut.load() && real.cut(fd, n); };
    {
        Running run(settingsFor(url, dir.path, key), io);
        CHECK(run.ready());
        full.store(true);
        CHECK_MSG(RegisterStatus::NO_ACCOUNT == run.add(100, "alice"), "an account without room for its record");
        CHECK("0" == sql(url, "SELECT count(*) FROM users"));
        CHECK(!run.r.view().ok && std::string::npos != run.r.view().state.find("No space left on device"));
        CHECK(run.r.view().failures > 0);
        full.store(false);
        CHECK(run.ready());
        // the disk refuses the sync, and with it the way back: the row stays pending until the file is whole again
        noSync.store(true);
        CHECK(RegisterStatus::NOT_CONFIRMED == run.add(100, "alice"));
        CHECK("1" == sql(url, "SELECT count(*) FROM users WHERE pending"));
        noSync.store(false);
        CHECK(run.ready());
        CHECK("0" == sql(url, "SELECT count(*) FROM users WHERE pending"));
        CHECK(RegisterStatus::DONE == run.add(101, "bob"));
    }
    whole(url, dir, key);
    // one failed sync, and a file that can be set back: no row stays, the username is free
    std::atomic<int> once{ 0 };
    io.sync = [&](int fd) {
        errno = EIO;
        return 1 != once.exchange(0) && real.sync(fd);
    };
    const std::size_t had = readRecords(dir.files()[0], key).records.size() - 1; // without the head
    {
        Running run(settingsFor(url, dir.path, key), io);
        // its day record is written, so the next sync is the registration's
        CHECK(run.ready() && within([&] { return run.r.view().records > had; }));
        once.store(1);
        CHECK(RegisterStatus::NO_ACCOUNT == run.add(102, "carol"));
        CHECK_MSG("0" == sql(url, "SELECT count(*) FROM users WHERE username = 'carol'"), "a refused account has a row");
        CHECK(run.ready());
        CHECK(RegisterStatus::DONE == run.add(102, "carol"));
    }
    whole(url, dir, key);
}

TEST(record_real_full_disk)
{
    const std::string small = gwtest::env("GW_TEST_SMALL_DIR");
    CHECK_MSG(!small.empty(), "no GW_TEST_SMALL_DIR: run by pg_it.py --small-disk");
    if (small.empty())
    {
        return;
    }
    const std::string url = migrated("rec_full");
    ReaderKey key;
    Running run(settingsFor(url, small, key));
    CHECK(run.ready());
    int made = 0;
    RegisterStatus st = RegisterStatus::DONE;
    for (int i = 1; i < 2000 && RegisterStatus::DONE == st; ++i)
    {
        st = run.add(i, "user_" + std::to_string(i));
        made += RegisterStatus::DONE == st ? 1 : 0;
    }
    CHECK_MSG(RegisterStatus::NO_ACCOUNT == st && made > 0, std::to_string(made));
    CHECK(std::to_string(made) == sql(url, "SELECT count(*) FROM users"));
}

TEST(record_database_goes_away)
{
    const std::string url = migrated("rec_db");
    TempDir dir;
    ReaderKey key;
    std::string cutAt;
    std::atomic<bool> armed{ false };
    auto io = UserRecordFile::systemIo();
    io.at = [&](const char *p) {
        if (armed.load() && cutAt == p)
        {
            armed.store(false);
            sql(url, "SELECT count(pg_terminate_backend(pid)) FROM pg_stat_activity WHERE datname = current_database() "
                     "AND pid <> pg_backend_pid()");
        }
    };
    {
        Running run(settingsFor(url, dir.path, key), io);
        CHECK(run.ready());
        cutAt = "reserved";
        armed.store(true);
        CHECK(RegisterStatus::NOT_CONFIRMED == run.add(100, "alice"));
        CHECK(run.ready());
        CHECK("0" == sql(url, "SELECT count(*) FROM users"));
        cutAt = "committed";
        armed.store(true);
        CHECK(RegisterStatus::NOT_CONFIRMED == run.add(101, "alice"));
        CHECK("1" == sql(url, "SELECT count(*) FROM users WHERE pending"));
        CHECK(run.ready());
        CHECK(RegisterStatus::CONFLICT == run.add(102, "alice"));
    }
    whole(url, dir, key);
}

// A gateway without the record inserts beside this one: the row is recorded without a restart.
TEST(record_finds_a_row_of_another_process)
{
    const std::string url = migrated("rec_other");
    TempDir dir;
    ReaderKey key;
    auto s = settingsFor(url, dir.path, key);
    s.lookMs = 50;
    {
        Running run(std::move(s));
        CHECK(run.ready() && within([&] { return run.r.view().records >= 1; }));
        sql(url, "INSERT INTO users (user_id, username, password_hash) VALUES (100, 'alice', 'pbkdf2$x')");
        CHECK(within([&] { return "0" == sql(url, "SELECT count(*) FROM users WHERE recorded_in IS NULL"); }));
        CHECK(run.ready());
    }
    whole(url, dir, key);
}

TEST(record_commits_are_durable)
{
    const std::string url = migrated("rec_durable");
    sql(url, "ALTER DATABASE rec_durable SET synchronous_commit = off");
    gwtest::seenCommits(url);
    TempDir dir;
    ReaderKey key;
    Running run(settingsFor(url, dir.path, key));
    CHECK_MSG(run.ready(), run.r.view().state);
    CHECK(RegisterStatus::DONE == run.add(100, "alice"));
    CHECK_MSG("on" == sql(url, gwtest::SEEN_COMMITS), "a registration's commit does not wait for the disk: " +
        sql(url, gwtest::SEEN_COMMITS));
}

// The open file is taken away, replaced or written over while the gateway runs: it is not written on unseen.
TEST(record_open_file_goes_away)
{
    const std::string url = migrated("rec_away");
    TempDir dir;
    ReaderKey key;
    auto s = settingsFor(url, dir.path, key);
    s.lookMs = 50;
    Running run(std::move(s));
    const auto day = [&] { // every row is in the file and its day record with it: nothing but looks is due
        return within([&] {
            const auto files = dir.files();
            return run.r.view().ok && !files.empty() && !readRecords(files.back(), key).of('D').empty();
        });
    };
    CHECK_MSG(day(), run.r.view().state);
    CHECK(RegisterStatus::DONE == run.add(100, "alice"));
    const std::string first = dir.files().back();
    CHECK(0 == ::unlink(first.c_str()));
    CHECK_MSG(within([&] { return 1 == dir.files().size() && first != dir.files()[0]; }),
        "the file is gone and the record says " + run.r.healthJson());
    if (dir.files().empty())
    {
        return;
    }
    CHECK_MSG(day(), run.r.view().state);
    whole(url, dir, key);
    // another file under the same name, with the same content: the next record goes into that one
    const std::string path = dir.files().back();
    const std::string copy = gwtest::readFile(path);
    gwtest::writeFile(dir.path + "/copy", copy);
    CHECK(0 == ::rename((dir.path + "/copy").c_str(), path.c_str()));
    std::this_thread::sleep_for(std::chrono::milliseconds(500));
    CHECK(run.ready());
    CHECK(RegisterStatus::DONE == run.add(101, "bob"));
    CHECK(1 == dir.files().size());
    whole(url, dir, key);
    // an older copy written over it
    CHECK(day());
    gwtest::writeFile(path, copy);
    CHECK_MSG(within([&] { return 2 == dir.files().size(); }), "an older copy went on: " + run.r.healthJson());
    CHECK_MSG(day(), run.r.view().state);
    CHECK(RegisterStatus::DONE == run.add(102, "carol"));
    whole(url, dir, key);
    CHECK_MSG(copy == gwtest::readFile(path), "the older copy was changed");
}

// The file was put back from an older copy: rows that carry its id are not in it. It stays, and a new one gets every row.
TEST(record_older_copy_of_the_file)
{
    const std::string url = migrated("rec_copy");
    TempDir dir;
    ReaderKey key;
    std::string copies[2]; // with the head and a day record only, and with one user of two
    for (std::string &copy : copies)
    {
        Running run(settingsFor(url, dir.path, key));
        CHECK_MSG(run.ready() && within([&] { return run.r.view().records > 0; }), run.r.view().state);
        CHECK(run.r.stop(5000));
        copy = gwtest::readFile(dir.files()[0]);
        Running next(settingsFor(url, dir.path, key));
        CHECK_MSG(next.ready(), next.r.view().state);
        const bool alice = "0" == sql(url, "SELECT count(*) FROM users");
        CHECK(RegisterStatus::DONE == next.add(alice ? 100 : 101, alice ? "alice" : "bob"));
        CHECK(next.r.stop(5000));
    }
    const std::string name = dir.files()[0].substr(dir.files()[0].rfind('/'));
    int n = 0;
    for (const std::string &copy : copies)
    {
        TempDir d;
        gwtest::writeFile(d.path + name, copy);
        sql(url, "UPDATE users SET recorded_in = '" + readRecords(d.path + name, key).records[0].str("file") + "'");
        {
            Running run(settingsFor(url, d.path, key));
            CHECK_MSG(run.ready(), run.r.view().state);
            CHECK_MSG(2 == d.files().size(), "an older copy of the file was gone on with");
            CHECK(RegisterStatus::DONE == run.add(110 + n, "more_" + std::to_string(n)));
            CHECK(run.r.stop(5000));
        }
        whole(url, d, key);
        CHECK_MSG(copy == gwtest::readFile(d.path + name), "the older copy was changed");
        Running again(settingsFor(url, d.path, key));
        CHECK_MSG(again.ready(), "the next start: " + again.r.view().state);
        CHECK(2 == d.files().size());
        ++n;
    }
    // its users count as before: a table without them is not written on
    TempDir d;
    gwtest::writeFile(d.path + name, copies[1]);
    const std::string empty = migrated("rec_copy_new");
    sql(empty, "INSERT INTO user_record_files (file, users) SELECT '" +
        readRecords(d.path + name, key).records[0].str("file") + "', 2");
    Running run(settingsFor(empty, d.path, key));
    refuses(run, empty, d);
}

// An error text of the server can show the row; the log and /health get none of it.
TEST(record_errors_name_nobody)
{
    const std::string url = migrated("rec_quiet");
    sql(url, "ALTER TABLE users ADD CONSTRAINT refuses CHECK (username <> 'mallory')");
    TempDir dir;
    ReaderKey key;
    std::string health;
    const std::string log = gwtest::capturedStderr(false, [&] {
        Running run(settingsFor(url, dir.path, key));
        CHECK(run.ready());
        CHECK(RegisterStatus::NOT_CONFIRMED == run.add(100, "mallory"));
        health = run.r.healthJson();
    });
    CHECK_MSG(std::string::npos != log.find("violates check constraint"), log);
    CHECK_MSG(std::string::npos == (log + health).find("mallory"), "a user's name in " + log + health);
}
