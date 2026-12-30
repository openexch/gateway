#ifndef GATEWAY_COMMON_PG_USER_STORE_H
#define GATEWAY_COMMON_PG_USER_STORE_H

#include <atomic>
#include <cstdint>
#include <memory>
#include <mutex>
#include <string>
#include <vector>

#include "gateway/common/PgConn.h"
#include "gateway/common/UserStore.h"
#include "gateway/common/WorkPool.h"

// PgUserStore - UserStore over libpq (PgConn): one connection per store worker, opened on first use and re-opened after any
// connection failure. Every connect and every statement has a client-side deadline of GATEWAY_PG_STATEMENT_TIMEOUT_MS
// (the server's statement_timeout is set to the same value), so a dead or partitioned server costs a worker at most
// that long; a deadline passed is UNAVAILABLE and the connection is dropped. After a failed connect no worker tries
// again for GATEWAY_PG_RETRY_MS: calls in that window are UNAVAILABLE at once (a cached token is then served stale
// without waiting for a doomed connect), and the WARN line of a failure is written at most once per window, with the
// count of lines held back.
//
// Schema. The migrations embedded at build time (db/migration/V<n>__<name>.sql, each with its sha256) are recorded in
// gateway_schema_migrations.
//   `migrate` (oe-gateway): startSchema() runs one thread with a connection of its own. It verifies the schema and
//   applies every missing migration in order, each in one transaction with its record, under a session advisory lock (N
//   gateways may start at once: one applies, the others try again and then verify). A migration has GATEWAY_PG_SCHEMA_
//   TIMEOUT_MS; any failure is tried again after GATEWAY_PG_RETRY_MS, for ever, with a WARN only when the cause
//   changes (pg::CauseLog). Until the schema is verified every call is UNAVAILABLE at once: a call never applies a migration, and
//   neither the process start nor the core session waits for this.
//   without it (oe-stream): never applies anything; each call verifies until the schema is there.
// A recorded version above this build's last one is a newer build's. Its record says whether an older build may go on
// (older_builds, from the migration file): only the exact word yes does, and only with every one of this build's own
// migrations recorded. A recorded migration whose sha256 differs from the embedded one, or any other version this build
// does not know, is a schema mismatch: every call is UNAVAILABLE, logged CRITICAL once (FrontLog), /health names it, and it is not tried
// again before a restart. Nothing is ever applied over a mismatch.

namespace openexchange { namespace gateway {

struct Migration
{
    int version;
    const char *name;
    const char *sql;
    const char *sha256;
    bool olderBuilds = false; // a build that does not know it may go on with a database that has it
};
// The embedded migrations, ascending (generated from db/migration at configure time).
const std::vector<Migration> &embeddedMigrations();

struct PgSettings
{
    std::string url;
    int workers = 2;
    std::int64_t statementTimeoutMs = 2000;
    bool migrate = true;
    std::int64_t retryMs = 1000; // no reconnect for this long after a failed connect; also the WARN interval
    std::int64_t schemaTimeoutMs = 600'000; // one migration (startSchema)
};

class PgUserStore final : public UserStore
{
public:
    explicit PgUserStore(PgSettings settings, std::vector<Migration> migrations = embeddedMigrations());
    ~PgUserStore() override;

    StoreStatus reserveUserId(int worker, const std::string &username, std::int64_t &userId) override;
    void returnUserId(std::int64_t userId) override;
    StoreStatus insertUser(int worker, std::int64_t userId, const std::string &username, const std::string &passwordHash,
        const std::string &tokenHash) override;
    StoreStatus findByUsername(int worker, const std::string &username, StoredUser &out) override;
    StoreStatus findByToken(int worker, const std::string &tokenHash, StoredUser &out) override;
    StoreStatus setToken(int worker, std::int64_t userId, const std::string &tokenHash) override;
    StoreStatus clearToken(int worker, std::int64_t userId, const std::string &tokenHash) override;
    StoreStatus takeOpenFunding(int worker, std::int64_t userId, const std::vector<std::int32_t> &wanted,
        std::vector<std::int32_t> &taken) override;
    StoreStatus noteFunding(int worker, std::int64_t userId, std::int32_t assetId, FundingNote note) override;
    std::int64_t sentFundingAtStart() const override { return m_sentFunding.load(std::memory_order_relaxed); }
    std::string state() const override;
    std::optional<UserIdRange> userIds() const override;

    // Starts the schema thread (`migrate` only; once). Returns at once.
    void startSchema();
    // Ends it, a migration in progress included, inside `boundMs`; false when it did not end (the caller exits).
    // True as well when only a host name lookup keeps it: libpq cannot leave that call, and the thread holds nothing.
    bool stopSchema(std::int64_t boundMs);
    bool schemaReady() const noexcept { return m_schemaVerified.load(std::memory_order_acquire); }

    int connected() const noexcept { return m_connected.load(std::memory_order_relaxed); }
    std::uint64_t failures() const noexcept { return m_failures.load(std::memory_order_relaxed); }
    std::uint64_t connectAttempts() const noexcept { return m_connectAttempts.load(std::memory_order_relaxed); }

private:
    enum class Schema : std::uint8_t
    {
        READY,
        MISSING,  // a migration is not recorded
        MISMATCH,
        FAILED    // the database did not answer
    };

    PgConn *ready(int worker);
    // Reads the recorded migrations and compares them with this build's; `missing` lists the ones not recorded.
    Schema verify(PgConn &c, std::vector<const Migration *> &missing, const char *&step, std::string &error);
    Schema apply(PgConn &c, const char *&step, std::string &error);
    void runSchema();
    void setReady();
    void readUserIds(PgConn &c);
    void readSentFunding(PgConn &c);
    void noteUserIds(std::int64_t last);
    void note(const char *what, const std::string &detail);

    PgSettings m_settings;
    std::vector<Migration> m_migrations;
    std::vector<std::unique_ptr<PgConn>> m_conns;
    std::atomic<bool> m_schemaVerified{ false };
    std::atomic<bool> m_mismatch{ false };
    std::atomic<bool> m_newerNoted{ false };
    std::atomic<bool> m_degraded{ false };
    std::atomic<int> m_connected{ 0 };
    std::atomic<std::uint64_t> m_failures{ 0 };
    std::atomic<std::int64_t> m_sentFunding{ 0 }; // as sentFundingAtStart()
    std::atomic<std::uint64_t> m_connectAttempts{ 0 };
    std::atomic<std::int64_t> m_retryAtNs{ 0 };      // no connect before this (steady clock)
    pg::WarnLimiter m_warns;
    // ids of refused registrations, taken before the sequence; at most one per registration in progress, and lost at a
    // restart (the sequence goes on behind them)
    std::mutex m_returnedMutex;
    std::vector<std::int64_t> m_returned;
    mutable std::mutex m_idsMutex;
    std::optional<UserIdRange> m_ids;
    int m_idsWarned = 0; // the percentage the last warning named
    pg::WarnLimiter m_idsWarns;
    mutable std::mutex m_stateMutex;
    std::string m_state;
    std::atomic<bool> m_schemaStarted{ false };
    std::atomic<bool> m_schemaStop{ false };
    std::atomic<bool> m_schemaConnecting{ false }; // inside the connect: no session, no lock
    WorkPool m_schemaPool; // the schema thread
};

}}

#endif
