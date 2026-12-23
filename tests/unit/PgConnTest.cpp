// PgConn without a server: the URL check, a stop while the resolver is silent, and the WARN rule of a loop that keeps
// failing. This binary's getaddrinfo stands in for the resolver: names under
// .stalled.test get no answer until the test ends the stall, every other call goes to the C library.
#include <dlfcn.h>
#include <netdb.h>

#include <atomic>
#include <chrono>
#include <cstring>
#include <string>
#include <thread>

#include "Check.h"
#include "gateway/common/PgConn.h"
#include "gateway/common/PgUserStore.h"

using namespace openexchange::gateway;

namespace {

std::atomic<bool> g_stalled{ false };
std::atomic<int> g_waiting{ 0 };

struct Stall
{
    Stall() { g_stalled = true; }
    ~Stall()
    {
        g_stalled = false;
        while (0 != g_waiting)
        {
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
    }
};

std::int64_t msSince(std::chrono::steady_clock::time_point t0)
{
    return std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - t0).count();
}

}

extern "C" int getaddrinfo(const char *node, const char *service, const addrinfo *hints, addrinfo **res)
{
    if (nullptr != node && nullptr != std::strstr(node, ".stalled.test"))
    {
        ++g_waiting;
        while (g_stalled)
        {
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
        }
        --g_waiting;
        return EAI_AGAIN;
    }
    using Real = int (*)(const char *, const char *, const addrinfo *, addrinfo **);
    static const Real real = reinterpret_cast<Real>(::dlsym(RTLD_NEXT, "getaddrinfo"));
    return real(node, service, hints, res);
}

TEST(pg_url_check)
{
    for (const char *good : { "postgresql://gw@127.0.0.1/gw", "postgres://gw:pw@db:5432/gateway", "postgresql://db/gw",
             "postgresql://gw:p%40s%2Fs%3A%25@db:5432/gw?sslmode=require", "postgresql://gw@a:5432,b:5433/gw",
             "postgresql://gw@a,b/gw", "postgresql://gw@[::1]:5432/gw", "postgresql:///gw?host=/run/postgresql",
             "postgresql://gw@127.0.0.1:5432/gw?passfile=/etc/oe@1/pgpass", "postgresql://gw:a?b@db/gw" })
    {
        CHECK_MSG(pg::validUrl(good), good);
    }
    for (const char *bad : { "", "mysql://x", "postgresql:/gw@db/gw", "postgresql://gw:s3cret@db/gw?nope=1",
             "postgresql://gw:s3cret%zz@db/gw", "postgresql://gw:s3cret@db:54x2/gw", "postgresql://gw:s3cret@db:0/gw",
             "postgresql://gw:s3cret@db:65536/gw", "postgresql://gw:s3c@ret@db/gw", "postgresql://gw:s3c/ret@db/gw",
             "postgresql://gw:s3cret/gw", "postgresql://gw:s3cret@[::1/gw", "host=db password=s3cret" })
    {
        CHECK_MSG(!pg::validUrl(bad), bad);
        PgConn c;
        std::string error;
        CHECK(!c.connect(bad, 1000, error) && error == "the PostgreSQL URL is not valid");
    }
}

TEST(pg_schema_stop_while_the_resolver_is_silent)
{
    PgSettings ps;
    ps.url = "postgresql://gw@db.stalled.test/gw";
    ps.statementTimeoutMs = 60'000;
    PgUserStore s(ps, {});
    const Stall stall; // ends before the store, whose destructor waits for the thread
    s.startSchema();
    const auto t0 = std::chrono::steady_clock::now();
    while (0 == g_waiting && msSince(t0) < 5000)
    {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    CHECK(1 == g_waiting);
    const auto t1 = std::chrono::steady_clock::now();
    CHECK(s.stopSchema(200)); // the thread is still in the lookup, holding nothing: not a failed stop
    CHECK(1 == g_waiting);
    CHECK_MSG(msSince(t1) < 1000, std::to_string(msSince(t1)) + " ms");
}

TEST(pg_cause_log)
{
    constexpr std::int64_t S = 1'000'000'000;
    const std::string refused = "connect failed: port 5432 failed: Connection refused";
    const std::string password = "connect failed: password authentication failed for user \"gw\"";
    pg::CauseLog log;
    CHECK(log.take(refused, 1 * S));
    CHECK(!log.take(refused, 2 * S) && !log.take(refused, 5000 * S)); // the same cause: once
    CHECK(log.take(password, 5001 * S));                             // another cause of the same step: at once
    CHECK(!log.take(refused, 5002 * S) && !log.take(password, 5003 * S)); // going back and forth is not a line per try
    CHECK(!log.take(refused, 5060 * S) && log.take(refused, 5061 * S));
    // changing numbers are the same cause
    int lines = 0;
    pg::CauseLog numbers;
    for (int i = 0; i < 100; ++i)
    {
        lines += numbers.take("migration failed: process " + std::to_string(i * 7919) + " waits, " + std::to_string(i) +
            " ms", i * S) ? 1 : 0;
    }
    CHECK_MSG(1 == lines, std::to_string(lines));
    // and texts that change in other ways are bounded
    lines = 0;
    pg::CauseLog words;
    for (int i = 0; i < 600; ++i)
    {
        lines += words.take(std::string(static_cast<std::size_t>(i + 1), 'x'), i * S) ? 1 : 0;
    }
    CHECK_MSG(lines >= 32 && lines <= 42, std::to_string(lines));
}
