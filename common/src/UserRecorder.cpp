#include "gateway/common/UserRecorder.h"

#include <algorithm>
#include <chrono>
#include <cstdlib>
#include <cstring>
#include <optional>

#include <pthread.h>

#include <boost/json.hpp>

#include "gateway/common/Api.h"
#include "gateway/common/Crypto.h"
#include "gateway/common/FrontLog.h"

namespace openexchange { namespace gateway {

namespace {

namespace json = boost::json;
using pg::Exec;
using pg::nowNs;
using pg::Result;

constexpr std::int64_t MS = 1'000'000;
constexpr std::uint64_t ROOM = 64 * 1024; // more than one record needs

std::string text(PGresult *r, int row, int column)
{
    return PQgetvalue(r, row, column);
}

std::string userText(const UserRecordFile &file, const std::string &userId, const std::string &username,
    const std::string &passwordHash, const std::string &createdAtUs)
{
    return json::serialize(json::object{ { "file", file.id() },
        { "record", std::to_string(file.next()) }, { "userId", userId }, { "username", username },
        { "passwordHash", passwordHash }, { "createdAtUs", createdAtUs } });
}

std::int64_t epochUs()
{
    return std::chrono::duration_cast<std::chrono::microseconds>(
        std::chrono::system_clock::now().time_since_epoch()).count();
}

// Says that the first $2 user records of the file $1 have their rows, and whose records come next. Before each write; a
// statement that comes late, after its answer was given up, takes nothing back.
std::string announce(const std::string &values)
{
    return "INSERT INTO user_record_files AS f (file, users, writing) " + values + " ON CONFLICT (file) DO UPDATE SET "
        "users = EXCLUDED.users, writing = EXCLUDED.writing WHERE f.users <= EXCLUDED.users";
}

// With the mark of the rows: the open file $1 has $2 user records, all with their rows.
constexpr const char *KNOWN = "WITH known AS (UPDATE user_record_files SET users = $2::bigint, writing = '{}' WHERE file = $1 "
                              "AND users < $2::bigint) ";

constexpr const char *CREATED_US = "(extract(epoch FROM created_at) * 1000000)::bigint";

}

UserRecorder::UserRecorder(UserRecorderSettings settings, std::function<bool()> schemaReady,
    std::function<std::int64_t()> genesisId, UserRecordFile::Io io) :
    m_s(std::move(settings)), m_schemaReady(std::move(schemaReady)), m_genesisId(std::move(genesisId)), m_at(io.at),
    m_file(m_s.dir, m_s.seal, std::move(io))
{
    m_view.state = "not started";
    m_pg.cancelWith(&m_stop);
}

UserRecorder::~UserRecorder()
{
    stop(5000);
}

void UserRecorder::start()
{
    std::lock_guard<std::mutex> lock(m_mutex);
    if (m_started || m_stop.load())
    {
        return;
    }
    m_started = m_running = true;
    m_thread = std::thread([this] {
        pthread_setname_np(pthread_self(), "gw-users-rec");
        run();
        std::lock_guard<std::mutex> l(m_mutex);
        m_running = false;
        m_ended.notify_all();
    });
}

bool UserRecorder::stop(std::int64_t boundMs)
{
    std::unique_lock<std::mutex> lock(m_mutex);
    m_stop.store(true);
    m_wake.notify_all();
    if (!m_thread.joinable())
    {
        return true;
    }
    if (!m_ended.wait_for(lock, std::chrono::milliseconds(boundMs), [this] { return !m_running; }))
    {
        m_thread.detach(); // a disk that does not answer: the caller exits the process
        return false;
    }
    lock.unlock();
    m_thread.join();
    return true;
}

bool UserRecorder::registerUser(NewUser user, std::function<void(RegisterStatus)> done)
{
    std::lock_guard<std::mutex> lock(m_mutex);
    if (m_stop.load() || m_jobs.size() >= m_s.queue)
    {
        return false;
    }
    m_jobs.push_back(Job{ std::move(user), std::move(done) });
    m_wake.notify_all();
    return true;
}

UserRecorder::View UserRecorder::view() const
{
    std::lock_guard<std::mutex> lock(m_mutex);
    return m_view;
}

// A failure is over when a fill came to its end: one is due from here on, `fillAfterMs` from now at the earliest.
void UserRecorder::failed(const std::string &why, std::int64_t fillAfterMs)
{
    if (0 == m_fillAtNs || fillAfterMs > 0)
    {
        fillFromStart(fillAfterMs);
    }
    {
        std::lock_guard<std::mutex> lock(m_mutex);
        m_view.ok = false;
        m_view.state = why;
        ++m_view.failures;
    }
    m_retryAtNs = nowNs() + m_s.pg.retryMs * MS;
    if (m_causes.take(why, nowNs()))
    {
        frontLog(FrontLevel::ERROR, "user record: %s; trying again every %lld ms", why.c_str(),
            static_cast<long long>(m_s.pg.retryMs));
    }
}

// The core or the schema is not there yet, as at every start: no failure.
void UserRecorder::waiting(const std::string &why)
{
    m_retryAtNs = nowNs() + 200 * MS;
    std::lock_guard<std::mutex> lock(m_mutex);
    m_view.ok = false;
    m_view.state = why;
}

void UserRecorder::committed()
{
    std::lock_guard<std::mutex> lock(m_mutex);
    m_view.records = m_file.records();
    m_view.lastSyncUs = epochUs();
}

// Until a fill from the first row on ended, it is not known whether a row is missing.
void UserRecorder::fillFromStart(std::int64_t afterMs)
{
    m_fillAtNs = std::max(m_fillAtNs, nowNs() + afterMs * MS);
    m_fillFrom = m_fillTo = m_dayFrom = m_dayRows = 0;
    std::lock_guard<std::mutex> lock(m_mutex);
    m_view.ok = false;
    m_view.state = "writing the rows that are missing";
}

Exec UserRecorder::exec(const std::string &sql, const std::vector<std::string> &params, Result &out, std::string &error)
{
    const Exec e = m_pg.exec(sql, params, m_s.pg.statementTimeoutMs, out, error, false);
    // the server's DETAIL line may show the row (its name and hash): the first line only goes to a log or to health
    error.resize(std::min(error.size(), error.find('\n')));
    return e;
}

UserRecorder::Missing UserRecorder::findFile(std::string &why)
{
    if (m_file.isOpen() || m_file.found())
    {
        return Missing::NOTHING;
    }
    m_genesis = m_genesisId();
    if (m_genesis <= 0)
    {
        why = "waiting for the core's config";
        return Missing::WAITING;
    }
    std::string error;
    if (!m_file.find(m_genesis, error))
    {
        why = error;
        return Missing::FILE;
    }
    if (!error.empty())
    {
        frontLog(FrontLevel::CRITICAL, "user record: %s; every row is written into a new file once the table is known to "
            "have the users of the old one", error.c_str());
    }
    m_checked = false;
    if (m_file.isOpen())
    {
        opened();
    }
    return Missing::NOTHING;
}

void UserRecorder::opened()
{
    frontLog(FrontLevel::INFO, "user record: file %s, %llu records", m_file.id().c_str(),
        static_cast<unsigned long long>(m_file.records()));
    {
        std::lock_guard<std::mutex> lock(m_mutex);
        m_view.file = m_file.id();
        m_view.records = m_file.records();
    }
    m_dayAtNs = 0; // a day record as soon as every row is in
    fillFromStart(0);
}

UserRecorder::Missing UserRecorder::ready(std::string &why)
{
    const Missing file = findFile(why);
    if (Missing::NOTHING != file)
    {
        return file;
    }
    if (!m_schemaReady())
    {
        why = "waiting for the users schema";
        return Missing::WAITING;
    }
    std::string error;
    if (!m_pg.ok())
    {
        m_checked = false; // it may be another database, or an older state of it
        if (!m_pg.connect(m_s.pg.url, m_s.pg.statementTimeoutMs, error, { pg::RAISE_SYNCHRONOUS_COMMIT }))
        {
            why = "database: " + error;
            return Missing::DATABASE;
        }
    }
    if (!m_checked)
    {
        const Missing users = checkUsers(why);
        if (Missing::USERS == users && m_file.changed())
        {
            m_file.close(); // a person took a file away, or put one there: the next try looks again
        }
        if (Missing::NOTHING != users)
        {
            return users;
        }
        m_checked = true;
    }
    if (!m_file.isOpen())
    {
        if (!m_file.create(m_genesis, error))
        {
            why = error;
            return Missing::FILE;
        }
        opened();
    }
    return Missing::NOTHING;
}

// Has the table every user of the open file, and of those before it that may have others? Sets the open file aside when it
// has fewer than the database knows of it: rows that carry its id are not in it.
UserRecorder::Missing UserRecorder::checkUsers(std::string &why)
{
    std::uint64_t known = 0;
    for (const UserRecordFile::Earlier &f : m_file.earlier())
    {
        const Missing m = checkUsers(f.id, f.users, known, why);
        if (Missing::NOTHING != m)
        {
            return m;
        }
    }
    if (!m_file.isOpen())
    {
        return Missing::NOTHING;
    }
    const Missing m = checkUsers(m_file.id(), m_file.users(), known, why);
#ifndef GW_NC_RECORD_OLDER_COPY
    if (Missing::NOTHING == m && m_file.users() < known)
    {
        frontLog(FrontLevel::CRITICAL, "user record: file %s has %llu user records and the database knows of %llu: it is an "
            "older copy; every row is written into a new file", m_file.id().c_str(),
            static_cast<unsigned long long>(m_file.users()), static_cast<unsigned long long>(known));
        m_file.setAside();
    }
#endif
    return m;
}

// Has the table the users of this file, which has `has` user records? `known` are the records of user_record_files; those
// of the one write it announces count too when all of these rows are there: the process was killed, or its answer lost,
// behind that write.
UserRecorder::Missing UserRecorder::checkUsers(const std::string &file, std::uint64_t has, std::uint64_t &known,
    std::string &why)
{
    Result r;
    std::string error;
    if (Exec::OK != exec("SELECT coalesce(max(f.users), 0), coalesce(max(cardinality(f.writing)), 0), (SELECT count(*) FROM "
                         "users u WHERE u.user_id = ANY((SELECT writing FROM user_record_files WHERE file = $1)::bigint[])), "
                         "EXISTS (SELECT 1 FROM users) FROM user_record_files f WHERE f.file = $1", { file }, r, error))
    {
        why = "database: " + error;
        return Missing::DATABASE;
    }
    known = static_cast<std::uint64_t>(std::atoll(PQgetvalue(r.get(), 0, 0)));
#ifdef GW_NC_RECORD_NO_ANNOUNCE
    const std::uint64_t writing = 0;
#else
    const auto writing = static_cast<std::uint64_t>(std::atoll(PQgetvalue(r.get(), 0, 1)));
#endif
    const auto written = static_cast<std::uint64_t>(std::atoll(PQgetvalue(r.get(), 0, 2)));
    const bool rows = "t" == text(r.get(), 0, 3);
#ifdef GW_NC_RECORD_ANY_TABLE
    const bool any = true;
#else
    const bool any = 0 == has;
#endif
    if (any || (rows && (has <= known || (has <= known + writing && writing == written))))
    {
        return Missing::NOTHING;
    }
    why = std::string("the user record has users that the database ") + (rows ? "lacks" : "lacks: it has none") +
        "; nobody can register until the users are loaded from the record into an empty users table (file " +
        file + ": " + std::to_string(has) + " user records, the database knows of " + std::to_string(known) + ")";
    return Missing::USERS;
}

RegisterStatus UserRecorder::registerNow(const NewUser &u)
{
    std::string error;
    const Missing missing = ready(error);
    if (Missing::WAITING == missing)
    {
        return RegisterStatus::UNAVAILABLE;
    }
    if (Missing::NOTHING != missing)
    {
        failed(error);
        return Missing::DATABASE == missing ? RegisterStatus::UNAVAILABLE : RegisterStatus::NO_ACCOUNT;
    }
    if (!m_file.reserve(ROOM, error))
    {
        failed(error);
        return RegisterStatus::NO_ACCOUNT;
    }
    const std::string id = std::to_string(u.userId);
    // a statement whose answer was lost may still be carried out: the fill looks after it must have ended
    const std::int64_t settledMs = 2 * m_s.pg.statementTimeoutMs + 1000;
    Result r;
    m_at("reserved");
    const Exec inserted = exec(std::string("WITH made AS (INSERT INTO users (user_id, username, password_hash, token_hash, "
        "token_issued_at, pending) VALUES ($3, $4, $5, decode($6, 'hex'), now(), TRUE) ON CONFLICT (username) DO NOTHING "
        "RETURNING user_id, ") + CREATED_US + " AS created_us), announced AS (" +
        announce("SELECT $1::text, $2::bigint, ARRAY[user_id] FROM made") + ") SELECT created_us FROM made",
        { m_file.id(), std::to_string(m_file.users()), id, u.username, u.passwordHash, crypto::hex(u.tokenHash) }, r, error);
    if (Exec::UNIQUE == inserted)
    {
        return RegisterStatus::ID_TAKEN;
    }
    if (Exec::OK != inserted)
    {
        failed("database: " + error, settledMs);
        return RegisterStatus::NOT_CONFIRMED;
    }
    if (0 == PQntuples(r.get()))
    {
        return RegisterStatus::CONFLICT;
    }
    m_at("inserted");
    UserRecordFile::Commit c = UserRecordFile::Commit::REVERTED;
    if (m_file.add(UserRecordFile::Kind::USER,
            userText(m_file, id, u.username, u.passwordHash, text(r.get(), 0, 0))))
    {
        c = m_file.commit(error);
    }
    else
    {
        error = "the record could not be sealed";
    }
    if (UserRecordFile::Commit::OK != c)
    {
        const std::string why = error;
        // only a record that is proven not to be there lets its row go: the username is free again then
        const bool gone = UserRecordFile::Commit::REVERTED == c && Exec::OK == exec("DELETE FROM users WHERE "
            "user_id = $1 AND pending", { id }, r, error) && 0 == std::strcmp("1", PQcmdTuples(r.get()));
        failed(why, gone ? 0 : settledMs);
        return gone ? RegisterStatus::NO_ACCOUNT : RegisterStatus::NOT_CONFIRMED;
    }
    committed();
    if (Exec::OK != exec(std::string(KNOWN) + "UPDATE users SET recorded_in = $1, pending = FALSE WHERE user_id = $3",
            { m_file.id(), std::to_string(m_file.users()), id }, r, error))
    {
        failed("database: " + error, settledMs);
        return RegisterStatus::NOT_CONFIRMED;
    }
    m_dayRows += u.userId <= m_dayFrom ? 1 : 0; // the day's count has passed it already
    m_at("marked");
    return RegisterStatus::DONE;
}

// A whole table is never read by one statement: it would run into the statement timeout at some millions of rows, and
// registrations wait on this thread.
bool UserRecorder::step(std::int64_t from, Step &out)
{
    Result r;
    std::string error;
    if (Exec::OK != exec("SELECT count(*), coalesce(max(user_id), 0), count(*) FILTER (WHERE recorded_in IS DISTINCT FROM "
                         "$1) FROM (SELECT user_id, recorded_in FROM users WHERE user_id > $2 ORDER BY user_id LIMIT " +
            std::to_string(m_s.step) + ") s", { m_file.id(), std::to_string(from) }, r, error))
    {
        failed("database: " + error);
        return false;
    }
    out.rows = std::atoll(PQgetvalue(r.get(), 0, 0));
    out.last = std::atoll(PQgetvalue(r.get(), 0, 1));
    out.missing = std::atoll(PQgetvalue(r.get(), 0, 2));
    return true;
}

// One step of the way through the table: a look at the next rows, or one batch of those that are not in the open file.
// False after a failure.
bool UserRecorder::fill()
{
    if (0 == m_fillTo)
    {
        Step next;
        if (!step(m_fillFrom, next))
        {
            return false;
        }
        if (0 == next.rows)
        {
            m_fillAtNs = 0;
            m_fillFrom = 0;
            std::lock_guard<std::mutex> lock(m_mutex);
            m_view.ok = true;
            m_view.state = "ready";
            return true;
        }
        (0 == next.missing ? m_fillFrom : m_fillTo) = next.last;
        return true;
    }
    Result r;
    std::string error;
    if (Exec::OK != exec(std::string("SELECT user_id, username, password_hash, ") + CREATED_US + " FROM users "
            "WHERE user_id > $2 AND user_id <= $3 AND recorded_in IS DISTINCT FROM $1 ORDER BY user_id LIMIT " +
            std::to_string(m_s.batch), { m_file.id(), std::to_string(m_fillFrom), std::to_string(m_fillTo) }, r, error))
    {
        failed("database: " + error);
        return false;
    }
    const int rows = PQntuples(r.get());
    if (0 == rows)
    {
        m_fillFrom = m_fillTo;
        m_fillTo = 0;
        return true;
    }
    std::string ids = "{";
    bool sealed = m_file.reserve(static_cast<std::uint64_t>(rows) * 1024, error);
    for (int i = 0; sealed && i < rows; ++i)
    {
        ids += (0 == i ? "" : ",") + text(r.get(), i, 0);
        sealed = m_file.add(UserRecordFile::Kind::USER, userText(m_file, text(r.get(), i, 0), text(r.get(), i, 1),
            text(r.get(), i, 2), text(r.get(), i, 3)));
        error = "a record could not be sealed";
    }
    if (!sealed)
    {
        m_file.forget();
        failed(error);
        return false;
    }
    const std::int64_t last = std::atoll(PQgetvalue(r.get(), rows - 1, 0));
    ids += "}";
    if (Exec::OK != exec(announce("VALUES ($1, $2::bigint, $3::bigint[])"), { m_file.id(), std::to_string(m_file.users()),
            ids }, r, error))
    {
        m_file.forget();
        failed("database: " + error);
        return false;
    }
    if (UserRecordFile::Commit::OK != m_file.commit(error))
    {
        failed(error);
        return false;
    }
    committed();
    m_at("filled");
    if (Exec::OK != exec(std::string(KNOWN) + "UPDATE users SET recorded_in = $1, pending = FALSE WHERE user_id = "
            "ANY($3::bigint[])", { m_file.id(), std::to_string(m_file.users()), ids }, r, error))
    {
        failed("database: " + error);
        return false;
    }
    m_fillFrom = last;
    return true;
}

// The day record: how many rows there are and the highest number, so the file moves on without registrations and a
// reader sees rows that never reached it. Counted one step at a time; the last step finds no more rows and writes it.
bool UserRecorder::day()
{
    Step next;
    if (!step(m_dayFrom, next))
    {
        return false;
    }
    if (0 != next.missing)
    {
        fillFromStart(0); // somebody else changed the table: the rows first
        return true;
    }
    if (0 != next.rows)
    {
        m_dayRows += next.rows;
        m_dayFrom = next.last;
        return true;
    }
    std::string error;
    const bool kept = m_file.reserve(ROOM, error) && m_file.add(UserRecordFile::Kind::DAY,
        json::serialize(json::object{ { "file", m_file.id() },
            { "record", std::to_string(m_file.next()) }, { "rows", std::to_string(m_dayRows) },
            { "highestUserId", std::to_string(m_dayFrom) }, { "atUs", std::to_string(epochUs()) } }));
    if (!kept || UserRecordFile::Commit::OK != m_file.commit(error))
    {
        failed(error.empty() ? "a record could not be sealed" : error);
        return false;
    }
    committed();
    m_dayAtNs = nowNs() + m_s.dayMs * MS;
    m_dayFrom = m_dayRows = 0;
    return true;
}

// The open file itself, and a row this process did not write (an older gateway beside it during an update, a person): one
// index lookup.
void UserRecorder::look()
{
    if (!m_file.inPlace())
    {
        frontLog(FrontLevel::CRITICAL, "user record: file %s was removed, replaced or written over by somebody else; the "
            "files are looked for again", m_file.id().c_str());
        fillFromStart(0);
        m_file.close();
        return;
    }
    Result r;
    std::string error;
    if (Exec::OK != exec("SELECT EXISTS (SELECT 1 FROM users WHERE recorded_in IS NULL)", {}, r, error))
    {
        failed("database: " + error);
        return;
    }
    if ("t" == text(r.get(), 0, 0))
    {
        fillFromStart(0);
    }
    m_lookAtNs = nowNs() + m_s.lookMs * MS;
}

void UserRecorder::run()
{
    while (!m_stop.load())
    {
        std::optional<Job> job;
        {
            std::unique_lock<std::mutex> lock(m_mutex);
            const std::int64_t due = std::max(m_retryAtNs,
                !m_file.isOpen() ? 0 : 0 != m_fillAtNs ? m_fillAtNs : std::min(m_dayAtNs, m_lookAtNs));
            const std::int64_t left = due - nowNs();
            if (left > 0)
            {
                m_wake.wait_for(lock, std::chrono::nanoseconds(left), [this] { return m_stop.load() || !m_jobs.empty(); });
            }
            if (m_stop.load())
            {
                return;
            }
            if (!m_jobs.empty())
            {
                job = std::move(m_jobs.front());
                m_jobs.pop_front();
            }
        }
        if (job)
        {
            job->done(registerNow(job->user));
            continue;
        }
        const std::int64_t now = nowNs();
        if (now < m_retryAtNs)
        {
            continue;
        }
        std::string why;
        const Missing missing = ready(why);
        if (Missing::WAITING == missing)
        {
            waiting(why);
        }
        else if (Missing::NOTHING != missing)
        {
            failed(why);
        }
        else if (0 != m_fillAtNs)
        {
            if (now >= m_fillAtNs)
            {
                fill();
            }
        }
        else if (now >= m_dayAtNs)
        {
            day();
        }
        else if (now >= m_lookAtNs)
        {
            look();
        }
    }
}

std::string UserRecorder::healthJson() const
{
    const View v = view();
    return "{\"ok\":" + std::string(v.ok ? "true" : "false") + ",\"state\":" + api::quote(v.state) + ",\"file\":" +
        (v.file.empty() ? std::string("null") : api::quote(v.file)) + ",\"records\":" + std::to_string(v.records) +
        "}";
}

std::string UserRecorder::metrics(const std::string &p) const
{
    const View v = view();
    const auto one = [&p](const char *name, const char *type, const char *help, const std::string &value) {
        return "# HELP " + p + name + " " + help + "\n# TYPE " + p + name + " " + type + "\n" + p + name + " " + value + "\n";
    };
    std::string out = one("user_record_ok", "gauge",
        "1 while every user row is in the open record file and the last write went well.", v.ok ? "1" : "0");
    out += one("user_record_records", "gauge", "Records committed in the open record file.", std::to_string(v.records));
    out += one("user_record_last_sync_seconds", "gauge",
        "When a record was last committed, epoch seconds; 0: not since the start.", std::to_string(v.lastSyncUs / 1'000'000));
    out += one("user_record_failures_total", "counter", "Attempts to write the user record that failed.",
        std::to_string(v.failures));
    return out;
}

}}
