#include "ProjectionStore.h"

#include <vector>

#include "cluster_tools/runtime/Supervisor.h"

#include "gateway/common/Crypto.h"

namespace openexchange { namespace gateway { namespace projector {

using pg::Exec;
using pg::Result;

namespace {

#ifdef PROJ_NC_WALLCLOCK_COLUMN
#include "gateway/projection_schema_nc_wallclock_column.inc" // test build only: the schema plus a wall-clock column
#else
#include "gateway/projection_schema.inc"
#endif

constexpr const char *PROJECTION_SCHEMA_NAME = "history_projection";
constexpr const char *PROJECTION_SCHEMA_FILE = "sql/history_projection.sql";

// pg_advisory_xact_lock key of the schema step: the eight bytes "oeprojsc" as a big-endian int64.
constexpr const char *SCHEMA_LOCK_KEY = "8026945547655607139";

// The state row's columns a takeover and a renewal read back, the mark of the history's start and whether this very
// transaction is on disk once it committed.
const std::string STATE_COLUMNS = std::string("epoch, applied_seq, applied_log_position, applied_order_id, halt_reason, "
    "halt_detail, ") + pg::COMMIT_IS_DURABLE + ", (SELECT epoch FROM oe_projection_start), (SELECT first_seq FROM "
    "oe_projection_start), (SELECT first_at_us FROM oe_projection_start), (SELECT reason FROM oe_projection_start), "
    "(SELECT (extract(epoch FROM set_at) * 1000000)::bigint FROM oe_projection_start)";
const std::string STATE_RETURNING = " RETURNING " + STATE_COLUMNS;

void readState(const Result &r, ProjectionState &state)
{
    PGresult *raw = r.get();
    state.epoch = PQgetisnull(raw, 0, 0) ? std::nullopt : std::optional<std::int64_t>(std::stoll(PQgetvalue(raw, 0, 0)));
    state.appliedSeq = std::stoll(PQgetvalue(raw, 0, 1));
    state.appliedLogPosition = std::stoll(PQgetvalue(raw, 0, 2));
    state.appliedOrderId = std::stoll(PQgetvalue(raw, 0, 3));
    state.haltReason = PQgetisnull(raw, 0, 4) ? std::nullopt : std::optional<std::string>(PQgetvalue(raw, 0, 4));
    state.haltDetail = PQgetisnull(raw, 0, 5) ? std::nullopt : std::optional<std::string>(PQgetvalue(raw, 0, 5));
    state.commitsDurable = 't' == PQgetvalue(raw, 0, 6)[0];
    state.start.reset();
    if (!PQgetisnull(raw, 0, 8))
    {
        state.start = HistoryStart{ std::stoll(PQgetvalue(raw, 0, 7)), std::stoll(PQgetvalue(raw, 0, 8)),
            std::stoll(PQgetvalue(raw, 0, 9)), PQgetvalue(raw, 0, 10), std::stoll(PQgetvalue(raw, 0, 11)) };
    }
}

std::int64_t rowsOf(const Result &r)
{
    if (!r)
    {
        return 0;
    }
    const char *n = PQcmdTuples(r.get());
    return nullptr == n || '\0' == *n ? 0 : std::stoll(n);
}

void rollback(PgConn &conn, std::int64_t timeoutMs)
{
    if (!conn.ok())
    {
        return;
    }
    Result r;
    std::string ignored;
    if (Exec::OK != conn.exec("ROLLBACK", {}, timeoutMs, r, ignored, false))
    {
        conn.close();
    }
}

// A SQLSTATE that says "the database holds something else" (a relation or object already there, an undefined or
// mismatched column, an insufficient privilege): not a transient failure.
bool foreignState(const std::string &state)
{
    return 0 == state.rfind("42", 0);
}

}

const char *nameOf(SchemaVerdict v) noexcept
{
    switch (v)
    {
        case SchemaVerdict::APPLIED: return "applied";
        case SchemaVerdict::PRESENT: return "present";
        case SchemaVerdict::FOREIGN: return "foreign";
        case SchemaVerdict::FAILED: break;
    }
    return "failed";
}

const char *nameOf(Hold h) noexcept
{
    switch (h)
    {
        case Hold::HELD: return "held";
        case Hold::LOST: return "lost";
        case Hold::FAILED: break;
    }
    return "failed";
}

const char *projectionSchemaSha256() noexcept
{
    return PROJECTION_SCHEMA_SHA256;
}

std::string newWriterToken()
{
    return crypto::hex(crypto::randomBytes(16));
}

bool connectProjection(PgConn &conn, const PgOptions &o, std::string &error)
{
    return conn.connect(o.url, o.statementTimeoutMs, error,
        { "SET idle_in_transaction_session_timeout = " + std::to_string(o.idleInTxTimeoutMs),
            "SET application_name = 'oe-projector'", "SET client_min_messages = warning", pg::RAISE_SYNCHRONOUS_COMMIT },
        0,
        { { "keepalives", "1" }, { "keepalives_idle", std::to_string(o.keepaliveIdleS) },
            { "keepalives_interval", std::to_string(o.keepaliveIntervalS) },
            { "keepalives_count", std::to_string(o.keepaliveCount) } });
}

SchemaVerdict migrate(PgConn &conn, std::int64_t timeoutMs, std::int64_t schemaTimeoutMs, std::string &detail)
{
    Result r;
    std::string error;
    auto failed = [&](const std::string &step) {
        const bool foreign = foreignState(conn.lastSqlState());
        detail = step + ": " + error;
        rollback(conn, timeoutMs);
        return foreign ? SchemaVerdict::FOREIGN : SchemaVerdict::FAILED;
    };
    auto refuse = [&](const std::string &why) {
        detail = why;
        rollback(conn, timeoutMs);
        return SchemaVerdict::FOREIGN;
    };
    if (Exec::OK != conn.exec("BEGIN", {}, timeoutMs, r, error, false))
    {
        return failed("BEGIN");
    }
    if (Exec::OK != conn.exec(std::string("SELECT pg_advisory_xact_lock(") + SCHEMA_LOCK_KEY + ")", {}, timeoutMs, r,
            error, false))
    {
        return failed("schema lock");
    }
    if (Exec::OK != conn.exec("CREATE TABLE IF NOT EXISTS oe_projection_schema (version INTEGER NOT NULL PRIMARY KEY, "
            "name TEXT NOT NULL, sha256 TEXT NOT NULL)", {}, timeoutMs, r, error, false))
    {
        return failed("oe_projection_schema");
    }
    if (Exec::OK != conn.exec("SELECT version, sha256 FROM oe_projection_schema ORDER BY version", {}, timeoutMs, r,
            error, false))
    {
        return failed("oe_projection_schema");
    }
    // the record must be exactly this binary's schema: version 1 with the file's sha256, nothing else
    const int recorded = PQntuples(r.get());
    if (recorded > 1)
    {
        return refuse("the database records " + std::to_string(recorded) +
            " history projection schema rows; this binary records one (version " +
            std::to_string(PROJECTION_SCHEMA_VERSION) + ")");
    }
    if (1 == recorded)
    {
        const int version = std::stoi(PQgetvalue(r.get(), 0, 0));
        const std::string sha = PQgetvalue(r.get(), 0, 1);
        if (version != PROJECTION_SCHEMA_VERSION)
        {
            return refuse("the database records history projection schema version " + std::to_string(version) +
                "; this binary records version " + std::to_string(PROJECTION_SCHEMA_VERSION) + " only");
        }
        if (sha != PROJECTION_SCHEMA_SHA256)
        {
            return refuse("the database records history projection schema sha256 " + sha + "; this binary's " +
                PROJECTION_SCHEMA_FILE + " has " + PROJECTION_SCHEMA_SHA256);
        }
        if (Exec::OK != conn.exec("COMMIT", {}, timeoutMs, r, error, false))
        {
            return failed("COMMIT");
        }
        detail = "schema present";
        return SchemaVerdict::PRESENT;
    }
    if (Exec::OK != conn.exec("SET LOCAL statement_timeout = " + std::to_string(schemaTimeoutMs), {}, timeoutMs, r,
            error, false))
    {
        return failed("SET LOCAL statement_timeout");
    }
    if (Exec::OK != conn.exec(PROJECTION_SCHEMA_SQL, {}, schemaTimeoutMs, r, error, true))
    {
        return failed(PROJECTION_SCHEMA_FILE);
    }
    if (Exec::OK != conn.exec("INSERT INTO oe_projection_schema (version, name, sha256) VALUES ($1, $2, $3)",
            { std::to_string(PROJECTION_SCHEMA_VERSION), PROJECTION_SCHEMA_NAME, PROJECTION_SCHEMA_SHA256 }, timeoutMs,
            r, error, false))
    {
        return failed("oe_projection_schema");
    }
    if (Exec::OK != conn.exec("COMMIT", {}, schemaTimeoutMs, r, error, false))
    {
        return failed("COMMIT");
    }
    detail = "schema applied";
    return SchemaVerdict::APPLIED;
}

bool readProjection(PgConn &conn, std::int64_t timeoutMs, ProjectionState &state, std::string &error)
{
    Result r;
    if (Exec::OK != conn.exec("SELECT " + STATE_COLUMNS + " FROM oe_projection_state", {}, timeoutMs, r, error, false))
    {
        return false;
    }
    if (1 != PQntuples(r.get()))
    {
        error = "oe_projection_state holds " + std::to_string(PQntuples(r.get())) + " rows";
        return false;
    }
    readState(r, state);
    return true;
}

WriterLease::Take WriterLease::takeover(PgConn &conn, std::int64_t timeoutMs, ProjectionState &state,
    std::string &error)
{
    m_held = false;
    const std::string token = newWriterToken();
    Result r;
#if defined(PROJ_NC_NO_FENCE)
    // test build only: the takeover ignores the lease
    const std::string sql = "UPDATE oe_projection_state SET writer_token = $1, lease_until = clock_timestamp() + $2::bigint * "
        "interval '1 millisecond', updated_at = clock_timestamp() WHERE singleton";
#else
    const std::string sql = "UPDATE oe_projection_state SET writer_token = $1, lease_until = clock_timestamp() + $2::bigint * "
        "interval '1 millisecond', updated_at = clock_timestamp() WHERE singleton AND (lease_until IS NULL OR "
        "lease_until < clock_timestamp())";
#endif
    if (Exec::OK != conn.exec(sql + STATE_RETURNING, { token, std::to_string(m_leaseMs) }, timeoutMs, r, error, false))
    {
        return Take::FAILED;
    }
    if (1 != PQntuples(r.get()))
    {
        return Take::STANDBY;
    }
    readState(r, state);
    m_token = token;
    m_held = true;
    return Take::WRITER;
}

Hold WriterLease::fenceInTransaction(PgConn &conn, std::int64_t timeoutMs, const std::string &set,
    std::vector<std::string> params, ProjectionState *state, std::string &error)
{
    params.insert(params.begin(), { m_token, std::to_string(m_leaseMs) });
#if defined(PROJ_NC_NO_FENCE) || defined(PROJ_NC_SELECT_FENCE)
    // test builds only: the state update is not conditional on the token
    const std::string where = " WHERE singleton AND $1::text IS NOT NULL";
#else
    const std::string where = " WHERE writer_token = $1";
#endif
#ifdef PROJ_NC_BEAT_ALWAYS
    const std::string always = ", beat_at = clock_timestamp()"; // test build only: every fence beats
#else
    const std::string always;
#endif
    Result r;
    if (Exec::OK != conn.exec("UPDATE oe_projection_state SET lease_until = clock_timestamp() + $2::bigint * interval "
            "'1 millisecond', updated_at = clock_timestamp()" + always + set + where + STATE_RETURNING, params,
            timeoutMs, r, error, false))
    {
        return Hold::FAILED;
    }
    if (1 != PQntuples(r.get()))
    {
        error = "the fence updated " + std::to_string(rowsOf(r)) + " rows: another copy holds the writer lease";
        return Hold::LOST;
    }
    if (nullptr != state)
    {
        readState(r, *state);
    }
    return Hold::HELD;
}

Hold WriterLease::renew(PgConn &conn, std::int64_t timeoutMs, ProjectionState &state, std::string &error)
{
    if (m_token.empty())
    {
        error = "no lease was ever taken";
        return Hold::LOST;
    }
    const Hold h = fenceInTransaction(conn, timeoutMs, "", {}, &state, error);
    m_held = Hold::HELD == h || (Hold::FAILED == h && m_held);
    if (Hold::LOST == h)
    {
        m_held = false;
    }
    return h;
}

namespace {

// the monotonic clock pj-duty stamps a probe's send time with (a host clock never reaches the database)
std::int64_t monotonicNs()
{
    return cluster_tools::runtime::Supervisor::monotonicNs();
}

// The beat statement (see ProjectionStore.h), after the fence of the same transaction. True with `written` when it
// moved beat_at.
bool writeBeat(PgConn &conn, std::int64_t timeoutMs, const std::string &token, const BeatCandidate &beat,
    bool &written, std::string &error)
{
    // the interval since the probe was sent, measured on this copy's monotonic clock as late as possible; the database
    // subtracts it from its own clock
    const std::int64_t sinceUs = std::max<std::int64_t>(0, (monotonicNs() - beat.sentAtNs) / 1000);
#if defined(PROJ_NC_BEAT_NO_EPOCH)
    // test build only: no genesis term (the probe's genesis is not compared, an EPOCH_MISMATCH halt does not stop it)
    const std::string sql = "UPDATE oe_projection_state SET beat_at = clock_timestamp() - $2::bigint * interval "
        "'1 microsecond', head_seq = $3::bigint WHERE writer_token = $1 AND $4::bigint IS NOT NULL AND applied_seq >= "
        "$3::bigint AND (halt_reason IS NULL OR halt_reason = 'EPOCH_MISMATCH') AND (beat_at IS NULL OR beat_at < "
        "clock_timestamp() - $2::bigint * interval '1 microsecond')";
#else
    const std::string sql = "UPDATE oe_projection_state SET beat_at = clock_timestamp() - $2::bigint * interval "
        "'1 microsecond', head_seq = $3::bigint WHERE writer_token = $1 AND epoch = $4::bigint AND applied_seq >= "
        "$3::bigint AND halt_reason IS NULL AND (beat_at IS NULL OR beat_at < clock_timestamp() - $2::bigint * "
        "interval '1 microsecond')";
#endif
    Result r;
    if (Exec::OK != conn.exec(sql, { token, std::to_string(sinceUs), std::to_string(beat.head),
            std::to_string(beat.genesis) }, timeoutMs, r, error, false))
    {
        return false;
    }
    written = 1 == rowsOf(r);
    return true;
}

}

Hold WriterLease::commitFenced(PgConn &conn, std::int64_t timeoutMs,
    const std::function<bool(PgConn &, std::string &)> &writes, const StateAdvance &advance, std::string &error,
    const std::function<void()> &beforeFence, const std::function<void()> &beforeCommit, bool *beatWritten, bool *durable)
{
    if (nullptr != beatWritten)
    {
        *beatWritten = false;
    }
    if (nullptr != durable)
    {
        *durable = false;
    }
    ProjectionState fenced;
    Result r;
    if (Exec::OK != conn.exec("BEGIN", {}, timeoutMs, r, error, false))
    {
        return Hold::FAILED;
    }
#if defined(PROJ_NC_SELECT_FENCE)
    // test build only: the fence is a SELECT before the writes
    if (Exec::OK != conn.exec("SELECT writer_token = $1 FROM oe_projection_state", { m_token }, timeoutMs, r, error,
            false))
    {
        rollback(conn, timeoutMs);
        return Hold::FAILED;
    }
    if (1 != PQntuples(r.get()) || 't' != PQgetvalue(r.get(), 0, 0)[0])
    {
        rollback(conn, timeoutMs);
        m_held = false;
        error = "another copy holds the writer lease";
        return Hold::LOST;
    }
#endif
    if (writes && !writes(conn, error))
    {
        rollback(conn, timeoutMs);
        return Hold::FAILED;
    }
    if (beforeFence)
    {
        beforeFence();
    }
    std::string set;
    std::vector<std::string> params;
    auto column = [&](const char *name, const std::optional<std::int64_t> &value) {
        if (value)
        {
            params.push_back(std::to_string(*value));
            set += std::string(", ") + name + " = $" + std::to_string(params.size() + 2);
        }
    };
    column("epoch", advance.epoch);
    column("applied_seq", advance.appliedSeq);
    column("applied_log_position", advance.appliedLogPosition);
    column("applied_order_id", advance.appliedOrderId);
    const Hold h = fenceInTransaction(conn, timeoutMs, set, params, &fenced, error);
    if (Hold::HELD != h)
    {
        rollback(conn, timeoutMs);
        if (Hold::LOST == h)
        {
            m_held = false;
        }
        return h;
    }
    bool beat = false;
    if (advance.beat && !writeBeat(conn, timeoutMs, m_token, *advance.beat, beat, error))
    {
        rollback(conn, timeoutMs);
        return Hold::FAILED;
    }
    if (beforeCommit)
    {
        beforeCommit();
    }
    if (Exec::OK != conn.exec("COMMIT", {}, timeoutMs, r, error, false))
    {
        // the outcome is not known: the caller reads the state row again before anything else is applied
        error = "COMMIT: " + error;
        conn.close();
        return Hold::FAILED;
    }
    if (nullptr != beatWritten)
    {
        *beatWritten = beat;
    }
    if (nullptr != durable)
    {
        *durable = fenced.commitsDurable;
    }
    return Hold::HELD;
}

Hold WriterLease::begin(PgConn &conn, std::int64_t timeoutMs, const HistoryStart &start, bool &refused, std::string &error)
{
    refused = false;
    error.clear();
    Result r;
    if (Exec::OK != conn.exec("BEGIN", {}, timeoutMs, r, error, false))
    {
        return Hold::FAILED;
    }
    // the fence first: from here on the row is locked, so what is read below cannot change before the COMMIT
    ProjectionState now;
    const Hold h = fenceInTransaction(conn, timeoutMs, "", {}, &now, error);
    if (Hold::HELD != h)
    {
        rollback(conn, timeoutMs);
        if (Hold::LOST == h)
        {
            m_held = false;
        }
        return h;
    }
    if (Exec::OK != conn.exec("SELECT EXISTS (SELECT 1 FROM oe_order_events) OR EXISTS (SELECT 1 FROM oe_orders) OR "
            "EXISTS (SELECT 1 FROM oe_fills)", {}, timeoutMs, r, error, false))
    {
        rollback(conn, timeoutMs);
        return Hold::FAILED;
    }
    if (now.start)
    {
        error = "the history has a start already, at journalSeq " + std::to_string(now.start->firstSeq);
    }
    else if (0 != now.appliedSeq || 't' == PQgetvalue(r.get(), 0, 0)[0])
    {
        error = "the history is not empty (applied up to journalSeq " + std::to_string(now.appliedSeq) + ")";
    }
    else if (now.epoch && *now.epoch != start.epoch)
    {
        error = "the history belongs to genesis " + std::to_string(*now.epoch) + ", the journals to " +
            std::to_string(start.epoch);
    }
    else if (start.firstSeq <= 1 || start.reason.empty())
    {
        error = "a start is a record above 1 and has a reason";
    }
    if (!error.empty())
    {
        refused = true;
        rollback(conn, timeoutMs);
        return Hold::HELD;
    }
    if (Exec::OK != conn.exec("INSERT INTO oe_projection_start (epoch, first_seq, first_at_us, reason) VALUES ($1, $2, $3, "
            "$4)", { std::to_string(start.epoch), std::to_string(start.firstSeq), std::to_string(start.firstAtUs),
                start.reason }, timeoutMs, r, error, false) ||
        Exec::OK != conn.exec("UPDATE oe_projection_state SET epoch = $1, applied_seq = $2, applied_log_position = 0, "
            "applied_order_id = 0, head_seq = NULL, beat_at = NULL, halt_reason = NULL, halt_detail = NULL WHERE "
            "writer_token = $3", { std::to_string(start.epoch), std::to_string(start.firstSeq - 1), m_token }, timeoutMs, r,
            error, false))
    {
        rollback(conn, timeoutMs);
        return Hold::FAILED;
    }
    if (Exec::OK != conn.exec("COMMIT", {}, timeoutMs, r, error, false))
    {
        error = "COMMIT: " + error;
        conn.close();
        return Hold::FAILED;
    }
    return Hold::HELD;
}

Hold WriterLease::rebuild(PgConn &conn, std::int64_t timeoutMs, std::int64_t lockTimeoutMs, std::string &error)
{
    Result r;
    if (Exec::OK != conn.exec("BEGIN", {}, timeoutMs, r, error, false))
    {
        return Hold::FAILED;
    }
    // the fence first: a copy that lost the lease truncates nothing
#ifdef PROJ_NC_REBUILD_KEEPS_BEAT
    // test build only: the rebuild keeps beat_at (the heartbeat view keeps its row through the rebuild)
    const char *reset = ", epoch = NULL, applied_seq = 0, applied_log_position = 0, applied_order_id = 0, head_seq = "
        "NULL, halt_reason = NULL, halt_detail = NULL";
#else
    const char *reset = ", epoch = NULL, applied_seq = 0, applied_log_position = 0, applied_order_id = 0, head_seq = "
        "NULL, beat_at = NULL, halt_reason = NULL, halt_detail = NULL";
#endif
    const Hold h = fenceInTransaction(conn, timeoutMs, reset, {}, nullptr, error);
    if (Hold::HELD != h)
    {
        rollback(conn, timeoutMs);
        if (Hold::LOST == h)
        {
            m_held = false;
        }
        return h;
    }
    // TRUNCATE takes an ACCESS EXCLUSIVE lock: it waits behind every open history read, and every new read queues behind
    // it. The wait is bounded; past it the transaction rolls back and the command is run again later.
    if (Exec::OK != conn.exec("SET LOCAL lock_timeout = " + std::to_string(lockTimeoutMs), {}, timeoutMs, r, error,
            false))
    {
        rollback(conn, timeoutMs);
        return Hold::FAILED;
    }
    if (Exec::OK != conn.exec("TRUNCATE oe_fills, oe_orders, oe_order_events, oe_projection_source_memo, "
            "oe_projection_replay", {}, timeoutMs, r, error, false))
    {
        rollback(conn, timeoutMs);
        return Hold::FAILED;
    }
    if (Exec::OK != conn.exec("COMMIT", {}, timeoutMs, r, error, false))
    {
        error = "COMMIT: " + error;
        conn.close();
        return Hold::FAILED;
    }
    return Hold::HELD;
}

void WriterLease::release(PgConn &conn, std::int64_t timeoutMs)
{
    if (!m_held || !conn.ok())
    {
        return;
    }
    Result r;
    std::string ignored;
    conn.exec("UPDATE oe_projection_state SET lease_until = NULL, updated_at = clock_timestamp() WHERE writer_token = $1",
        { m_token }, timeoutMs, r, ignored, false);
    m_held = false;
}

}}}
