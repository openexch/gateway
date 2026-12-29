#ifndef GATEWAY_COMMON_PG_CONN_H
#define GATEWAY_COMMON_PG_CONN_H

#include <atomic>
#include <cstdint>
#include <memory>
#include <set>
#include <string>
#include <utility>
#include <vector>

#include <libpq-fe.h>

// PgConn - the one libpq connection the gateway's stores share (the users store, PgUserStore, and the history read
// layer, PgHistoryStore): non-blocking libpq with a client-side deadline on every connect and every statement, so a
// dead or partitioned server costs the calling worker at most that long. The server's statement_timeout is set to the
// same value at connect. A deadline passed or a lost connection closes the connection; the next call reconnects.
// Each worker of a store owns one PgConn: a PgConn is never shared between threads.

namespace openexchange { namespace gateway {

namespace pg {

std::int64_t nowNs();

struct ResultDeleter
{
    void operator()(PGresult *r) const noexcept { PQclear(r); }
};
using Result = std::unique_ptr<PGresult, ResultDeleter>;

enum class Exec : std::uint8_t
{
    OK,
    UNIQUE, // SQLSTATE 23505
    FAILED  // any other error, a lost connection or the deadline
};

// A WARN line at most once per interval, with the count of lines held back since the last one (lock-free; the
// stores' failure log, and the gateway's log of repeated core refusals).
class WarnLimiter
{
public:
    // True when this line is written now; `held` is then the count of lines held back before it.
    bool take(std::int64_t intervalNs, std::uint64_t &held);

private:
    std::atomic<std::int64_t> m_lastNs{ 0 };
    std::atomic<std::uint64_t> m_held{ 0 };
};

// Whether a cause is worth a WARN line in a loop that fails the same way for a long time: a cause not logged before is
// logged at once, one logged before only when it is not the last one logged and that line is a minute old. Numbers in
// the text (ports, process ids, durations) do not make a new cause. One thread.
class CauseLog
{
public:
    bool take(const std::string &cause, std::int64_t atNs);

private:
    std::set<std::string> m_seen;
    std::string m_last;
    std::int64_t m_lastNs = 0;
};

// The largest value of PostgreSQL's millisecond settings (statement_timeout); above it every connect fails.
constexpr std::int64_t TIMEOUT_MAX_MS = 2'147'483'647;

// The largest TCP keepalive times (s) and count Linux takes; above them every connect fails.
constexpr std::int64_t KEEPALIVE_MAX_S = 32'767;
constexpr std::int64_t KEEPALIVE_MAX_COUNT = 127;

// postgresql://user[:password]@host[:port]/database (or postgres://), what libpq takes at a connect: user, host and
// database are named, the only parameters are passfile, sslmode and sslrootcert, each once, the ports are ports and as many
// as the hosts (or one), and '@' stands only where the user part ends (libpq reads a name or password holding a plain
// '@', '/' or ':' as another part of the URL). `userElsewhere`: the user is another setting and may be left out.
bool validUrl(const std::string &url, bool userElsewhere = false);

// What is wrong with the TLS parameters of a valid URL, "" when nothing is; never a value. A URL that names sslmode
// demands TLS (require, verify-ca, verify-full), and a verified one names its certificate authority, so that neither a
// fallback nor libpq's default file decides. Without sslmode the connection is libpq's default.
std::string tlsProblem(const std::string &url);

// One option of a valid URL as libpq reads it (user, sslrootcert, ...), "" when the URL has none.
std::string urlOption(const std::string &url, const char *keyword);

// Every environment variable by which libpq changes a connection behind the URL: those of its options, and those it
// reads on its own. HOME is not one of them (~/.pgpass and ~/.postgresql; systemd sets it for every unit).
std::vector<std::string> libpqVariables();

// A COMMIT that answered is on the server's disk only with these three settings. A writer that names its cursor as durable
// raises synchronous_commit when it is off (never lowers it: remote_apply and the like stay), and reads the settings
// inside the transaction it commits, because a role, a database or a pooler can change them behind the session.
// Not covered: a failover to a standby that had not received the commit yet.
inline constexpr const char *RAISE_SYNCHRONOUS_COMMIT = "SELECT set_config('synchronous_commit', 'on', false) WHERE "
    "current_setting('synchronous_commit') = 'off'";
inline constexpr const char *COMMIT_IS_DURABLE = "(current_setting('fsync') = 'on' AND current_setting('full_page_writes') "
    "= 'on' AND current_setting('synchronous_commit') <> 'off')";

}

class PgConn
{
public:
    ~PgConn() { close(); }

    void close();
    bool ok() const { return nullptr != m_pg && CONNECTION_OK == PQstatus(m_pg); }

    // Connects, switches to non-blocking, sets statement_timeout to `timeoutMs`, then runs each of `setup` (fixed
    // statements, never user input), all inside `budgetMs` (0: `timeoutMs`; a caller with a deadline of its own passes
    // what is left of it). `options` are libpq connection keywords given after the URL (they take precedence over the
    // same keyword inside it), e.g. the TCP keepalive bounds. False with `error` set on any failure (the connection is
    // closed).
    bool connect(const std::string &url, std::int64_t timeoutMs, std::string &error,
        const std::vector<std::string> &setup = {}, std::int64_t budgetMs = 0,
        const std::vector<std::pair<std::string, std::string>> &options = {});

    // One statement with text parameters (or, `simple`, a script of statements without parameters). The last result
    // is kept in `out`; any error result makes the call fail with its message. After a failure lastSqlState() holds
    // the server's SQLSTATE ("" when the failure was not the server's answer) and deadlinePassed() whether the client
    // deadline ended it.
    pg::Exec exec(const std::string &sql, const std::vector<std::string> &params, std::int64_t timeoutMs,
        pg::Result &out, std::string &error, bool simple = false);

    const std::string &lastSqlState() const noexcept { return m_sqlState; }
    bool deadlinePassed() const noexcept { return m_deadline; }

    // `cancel` (set by another thread) ends a wait of this connection within 100 ms, as a passed deadline does.
    void cancelWith(const std::atomic<bool> *cancel) noexcept { m_cancel = cancel; }

    bool counted = false; // the owning store counts this connection as connected

private:
    bool waitSocket(bool forWrite, std::int64_t deadlineNs);

    PGconn *m_pg = nullptr;
    std::string m_sqlState;
    bool m_deadline = false;
    const std::atomic<bool> *m_cancel = nullptr;
};

}}

#endif
