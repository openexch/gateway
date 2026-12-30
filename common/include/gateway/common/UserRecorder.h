#ifndef GATEWAY_COMMON_USER_RECORDER_H
#define GATEWAY_COMMON_USER_RECORDER_H

#include <atomic>
#include <condition_variable>
#include <cstdint>
#include <deque>
#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <thread>

#include "gateway/common/PgUserStore.h"
#include "gateway/common/UserRecordFile.h"

// UserRecorder - registrations with a second copy of the row: a sealed record in a file on this host
// (GATEWAY_USER_RECORD_DIR), so the user list outlives the loss of the database's host.
//
// The order of one registration: the room in the file, the row (pending), the record synced, the row's recorded_in
// with pending cleared, the answer. So a confirmed registration always has its record, and a record always had its row
// first: an id with a record is never handed out again.
//   - the file cannot take the record: the row is deleted again, and nobody has an account (NO_ACCOUNT).
//   - the end is not known (the database went away in between, the process was killed): the row stays pending, cannot
//     log in, and is finished here (NOT_CONFIRMED).
//
// One rule brings every file up to date: a row whose recorded_in is not the open file's id is written into it. It
// covers rows from before the record was switched on, a lost file, another key and another genesis.
//
// A record always has its row, so a file with users the table lacks means another table: a new database, or one put
// back from an older backup. Nobody is registered then, because the names and ids in the file are taken; the
// users have to be loaded from the file. The same holds for a file that is damaged or for another key, before a new one is
// made beside it. A file with fewer users than the database knows of it was put back from an older copy: it is set aside,
// and a new one gets every row. The database's user_record_files says how many user records it knows of, and
// each write is announced there first, so a process killed in between is not taken for that.
//
// All of it runs on one thread (gw-users-rec) with a connection of its own. Login, logout and token lookups never wait
// for it. One gateway writes a database's record: two would write each other's rows again and again.

namespace openexchange { namespace gateway {

struct NewUser
{
    std::int64_t userId = 0;
    std::string username;
    std::string passwordHash;
    std::string tokenHash; // 32 raw bytes
};

enum class RegisterStatus : std::uint8_t
{
    DONE,
    CONFLICT,      // the username is taken; no row was written and the id is free
    ID_TAKEN,      // the id has a row already; nothing was written
    NO_ACCOUNT,    // the record cannot be written, or holds users the table lacks; no account was made
    NOT_CONFIRMED, // the row may be there; it cannot log in before it is finished
    UNAVAILABLE    // the database cannot answer
};

class UserRecord
{
public:
    virtual ~UserRecord() = default;
    // False when the queue is full: nothing was done and `done` never runs. `done` runs on the recorder's thread.
    virtual bool registerUser(NewUser user, std::function<void(RegisterStatus)> done) = 0;
    virtual std::string healthJson() const = 0; // one JSON object
    virtual std::string metrics(const std::string &prefix) const = 0;
};

struct UserRecorderSettings
{
    PgSettings pg;
    std::string dir;
    std::shared_ptr<const RecordSeal> seal;
    std::size_t queue = 32;
    std::int64_t dayMs = 24 * 3600 * 1000; // between two day records
    std::size_t batch = 200;               // rows a fill writes with one sync
    std::size_t step = 20'000;             // rows one statement looks at; a registration waits for one at most
    std::int64_t lookMs = 60'000;          // between two looks for a row another process inserted
};

class UserRecorder final : public UserRecord
{
public:
    // `schemaReady`: the users schema is applied. `genesisId`: the core's, 0 while it is not known. Both are called on
    // the recorder's thread.
    UserRecorder(UserRecorderSettings settings, std::function<bool()> schemaReady,
        std::function<std::int64_t()> genesisId, UserRecordFile::Io io = UserRecordFile::systemIo());
    ~UserRecorder() override;

    void start();
    // Runs no queued registration; false when the thread did not end inside `boundMs` (the caller exits the process).
    bool stop(std::int64_t boundMs);

    bool registerUser(NewUser user, std::function<void(RegisterStatus)> done) override;
    std::string healthJson() const override;
    std::string metrics(const std::string &prefix) const override;

    struct View
    {
        bool ok = false;              // the file is open, every row is in it, and the last write went well
        std::string state;            // why not
        std::string file;             // its id
        std::uint64_t records = 0;    // committed in it
        std::int64_t lastSyncUs = 0;  // when a record was last committed, epoch microseconds; 0: not yet
        std::uint64_t failures = 0;
    };
    View view() const;

private:
    struct Job
    {
        NewUser user;
        std::function<void(RegisterStatus)> done;
    };

    void run();
    enum class Missing : std::uint8_t { NOTHING, WAITING, FILE, DATABASE, USERS };
    Missing ready(std::string &why);
    Missing findFile(std::string &why);
    void opened();
    Missing checkUsers(std::string &why);
    Missing checkUsers(const std::string &file, std::uint64_t has, std::uint64_t &known, std::string &why);
    RegisterStatus registerNow(const NewUser &user);
    // What the next `step` rows behind `from` hold.
    struct Step
    {
        std::int64_t rows = 0;
        std::int64_t last = 0;    // the highest user id among them
        std::int64_t missing = 0; // of them, not in the open file
    };
    bool step(std::int64_t from, Step &out);
    bool fill();
    bool day();
    void look();
    pg::Exec exec(const std::string &sql, const std::vector<std::string> &params, pg::Result &out, std::string &error);
    void failed(const std::string &why, std::int64_t fillAfterMs = 0);
    void waiting(const std::string &why);
    void committed();
    void fillFromStart(std::int64_t afterMs);

    UserRecorderSettings m_s;
    std::function<bool()> m_schemaReady;
    std::function<std::int64_t()> m_genesisId;
    std::function<void(const char *)> m_at;
    UserRecordFile m_file;

    // the recorder's thread only
    PgConn m_pg;
    pg::CauseLog m_causes;
    std::int64_t m_genesis = 0;   // whose files were looked for
    bool m_checked = false;       // on this connection the table has every user of the files that count
    std::int64_t m_fillAtNs = 0;  // when the next fill is due; 0: none is
    std::int64_t m_fillFrom = 0;  // the last user id this fill has passed
    std::int64_t m_fillTo = 0;    // the end of the step that is being written; 0: look at the next one
    std::int64_t m_dayAtNs = 0;   // when the next day record is due
    std::int64_t m_dayFrom = 0;   // the last user id its count has passed
    std::int64_t m_dayRows = 0;   // the rows up to there
    std::int64_t m_lookAtNs = 0;  // when the next look is due
    std::int64_t m_retryAtNs = 0; // nothing but a registration is tried before this

    mutable std::mutex m_mutex;
    std::condition_variable m_wake;
    std::condition_variable m_ended;
    std::deque<Job> m_jobs;
    View m_view;
    bool m_started = false;
    bool m_running = false;
    std::atomic<bool> m_stop{ false };
    std::thread m_thread;
};

}}

#endif
