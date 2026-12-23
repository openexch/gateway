#include "gateway/common/PgConn.h"

#include <poll.h>
#include <sys/socket.h>
#include <sys/un.h>

#include <unistd.h>

#include <algorithm>
#include <cctype>
#include <chrono>
#include <cstdio>
#include <cstring>

#include "cluster_tools/runtime/JournalLine.h"
#include "gateway/common/FrontLog.h"

namespace openexchange { namespace gateway {

using cluster_tools::runtime::journalStream;

namespace pg {

std::int64_t nowNs()
{
    return std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now().time_since_epoch())
        .count();
}

bool WarnLimiter::take(std::int64_t intervalNs, std::uint64_t &held)
{
    const std::int64_t now = nowNs();
    std::int64_t last = m_lastNs.load(std::memory_order_acquire);
    if ((0 == last || now - last >= intervalNs) && m_lastNs.compare_exchange_strong(last, now, std::memory_order_acq_rel))
    {
        held = m_held.exchange(0, std::memory_order_acq_rel);
        return true;
    }
    m_held.fetch_add(1, std::memory_order_relaxed);
    return false;
}

bool CauseLog::take(const std::string &cause, std::int64_t atNs)
{
    std::string key;
    for (const char c : cause)
    {
        const bool digit = 0 != std::isdigit(static_cast<unsigned char>(c));
        if (!digit || key.empty() || '#' != key.back())
        {
            key += digit ? '#' : c;
        }
    }
    if (key == m_last)
    {
        return false;
    }
    const bool fresh = 0 == m_seen.count(key) && m_seen.size() < 32;
    if (!fresh && atNs - m_lastNs < 60'000'000'000)
    {
        return false;
    }
    if (fresh)
    {
        m_seen.insert(key);
    }
    m_last = key;
    m_lastNs = atNs;
    return true;
}

namespace {

struct ConninfoDeleter
{
    void operator()(PQconninfoOption *o) const noexcept { PQconninfoFree(o); }
};
using Conninfo = std::unique_ptr<PQconninfoOption, ConninfoDeleter>;

// The URL's options, nullptr when libpq cannot parse it. libpq's own text is dropped: it quotes the URL.
Conninfo parseUrl(const std::string &url)
{
    char *text = nullptr;
    Conninfo options(PQconninfoParse(url.c_str(), &text));
    PQfreemem(text);
    return options;
}

// The comma separated items of one option, none when it is not in the URL.
std::vector<std::string> itemsOf(const Conninfo &options, const char *keyword)
{
    std::vector<std::string> out;
    for (const PQconninfoOption *o = options.get(); nullptr != o && nullptr != o->keyword; ++o)
    {
        if (0 != std::strcmp(keyword, o->keyword) || nullptr == o->val || '\0' == *o->val)
        {
            continue;
        }
        std::string item;
        for (const char *p = o->val;; ++p)
        {
            if (',' != *p && '\0' != *p)
            {
                item += *p;
                continue;
            }
            out.push_back(item);
            item.clear();
            if ('\0' == *p)
            {
                break;
            }
        }
    }
    return out;
}

std::string valueOf(const Conninfo &options, const char *keyword)
{
    for (const PQconninfoOption *o = options.get(); nullptr != o && nullptr != o->keyword; ++o)
    {
        if (0 == std::strcmp(keyword, o->keyword) && nullptr != o->val)
        {
            return o->val;
        }
    }
    return {};
}

// A Unix socket's directory (or abstract name) instead of a host name.
bool isSocket(const std::string &host)
{
    return !host.empty() && ('/' == host[0] || '@' == host[0]);
}

bool isPort(const std::string &text)
{
    return !text.empty() && text.size() <= 5 && std::string::npos == text.find_first_not_of("0123456789") &&
        std::stoi(text) >= 1 && std::stoi(text) <= 65535;
}

}

bool validUrl(const std::string &url, bool userElsewhere)
{
    const std::size_t scheme = 0 == url.rfind("postgresql://", 0) ? 13 : 0 == url.rfind("postgres://", 0) ? 11 : 0;
    if (0 == scheme || std::string::npos != url.find('\0'))
    {
        return false;
    }
    // as libpq reads it: the user part ends at the first '@' before the first '/'
    std::string rest = url.substr(scheme);
    const std::size_t end = rest.find_first_of("@/");
    if (std::string::npos != end && '@' == rest[end])
    {
        rest.erase(0, end + 1);
    }
    const std::size_t query = rest.find('?');
    if (std::string::npos != rest.substr(0, query).find('@'))
    {
        return false;
    }
    if (std::string::npos != query)
    {
        std::set<std::string> left{ "passfile", "sslmode", "sslrootcert" };
        std::string parameters = rest.substr(query + 1) + '&';
        for (std::size_t at; std::string::npos != (at = parameters.find('&')); parameters.erase(0, at + 1))
        {
            const std::size_t equals = parameters.find('=');
            // each once and with a value: libpq reads an empty one as its default
            if (std::string::npos == equals || equals + 1 >= at || 0 == left.erase(parameters.substr(0, equals)))
            {
                return false;
            }
        }
    }
    const Conninfo options = parseUrl(url);
    if (!options || (!userElsewhere && itemsOf(options, "user").empty()) || itemsOf(options, "dbname").empty())
    {
        return false;
    }
    const std::vector<std::string> hosts = itemsOf(options, "host");
    const std::vector<std::string> ports = itemsOf(options, "port");
    if (hosts.empty() || (ports.size() > 1 && ports.size() != hosts.size()))
    {
        return false;
    }
    for (const std::string &port : ports)
    {
        if (!port.empty() && !isPort(port)) // an empty item is the default port
        {
            return false;
        }
    }
    for (const std::string &host : hosts)
    {
        // a directory is a Unix socket, whose whole path has to fit its address (the longest port is assumed)
        if (host.empty() || (isSocket(host) && host.size() + std::strlen("/.s.PGSQL.65535") >= sizeof(sockaddr_un::sun_path)))
        {
            return false;
        }
    }
    return true;
}

std::string tlsProblem(const std::string &url)
{
    const Conninfo options = parseUrl(url);
    const std::string mode = valueOf(options, "sslmode");
    const std::string authority = valueOf(options, "sslrootcert");
    if (mode.empty())
    {
        return authority.empty() ? "" : "sslrootcert needs sslmode (require, verify-ca or verify-full): without it the "
            "connection may go on without TLS";
    }
    if ("disable" == mode || "allow" == mode || "prefer" == mode)
    {
        return "sslmode must be require, verify-ca or verify-full: any other one lets the connection go on without TLS";
    }
    if ("require" != mode && "verify-ca" != mode && "verify-full" != mode)
    {
        return "sslmode must be exactly require, verify-ca or verify-full";
    }
    if (authority.empty() && "require" != mode)
    {
        return "sslmode verify-ca and verify-full need sslrootcert, the file of the certificate authority";
    }
    if (!authority.empty() && '/' != authority[0])
    {
        return "sslrootcert must be an absolute path";
    }
    for (const std::string &host : itemsOf(options, "host"))
    {
        if (isSocket(host))
        {
            return "sslmode has no effect on a Unix socket: name a host, or leave it out";
        }
    }
    return {};
}

std::string urlOption(const std::string &url, const char *keyword)
{
    return valueOf(parseUrl(url), keyword);
}

std::vector<std::string> libpqVariables()
{
    // read outside the options: the service file, the old form of sslmode=require, the messages' directory, and the
    // session settings of the startup packet
    std::vector<std::string> out{ "PGSERVICEFILE", "PGSYSCONFDIR", "PGREQUIRESSL", "PGLOCALEDIR", "PGDATESTYLE", "PGTZ",
        "PGGEQO" };
    const Conninfo options = parseUrl(""); // every option; unlike PQconndefaults it reads no environment and no file
    for (const PQconninfoOption *o = options.get(); nullptr != o && nullptr != o->keyword; ++o)
    {
        if (nullptr != o->envvar)
        {
            out.emplace_back(o->envvar);
        }
    }
    return out;
}

}

using pg::Exec;
using pg::nowNs;
using pg::Result;

namespace {

// The server's notices ("relation ... already exists, skipping"). libpq prints them on stderr as they are; under the
// journal each is a log line of its own severity.
void onNotice(void *, const PGresult *notice)
{
    if (!journalStream(STDERR_FILENO))
    {
        std::fputs(PQresultErrorMessage(notice), stderr);
        return;
    }
    const char *severity = PQresultErrorField(notice, PG_DIAG_SEVERITY_NONLOCALIZED);
    const char *text = PQresultErrorField(notice, PG_DIAG_MESSAGE_PRIMARY);
    frontLog(nullptr != severity && 0 == std::strcmp("WARNING", severity) ? FrontLevel::WARN : FrontLevel::INFO,
        "PostgreSQL: %s", nullptr == text ? PQresultErrorMessage(notice) : text);
}

}

namespace {

// libpq's text of a failed connect: kept when it says what the server or the resolver answered (it names the host and
// the port); a refusal of an option quotes the option's value, an old password file's path follows the answer, and a
// certificate authority that cannot be read is named by its path.
std::string connectFailure(const PGconn *pg, const std::string &authority)
{
    std::string text = PQerrorMessage(pg);
    if (0 != text.rfind("connection to server ", 0) && 0 != text.rfind("could not translate host name ", 0))
    {
        return "libpq refused the connection settings";
    }
    text.erase(std::min(text.size(), text.find("password retrieved from file ")));
    for (std::size_t at; !authority.empty() && std::string::npos != (at = text.find(authority));)
    {
        text.replace(at, authority.size(), "(sslrootcert)");
    }
    return text;
}

}

void PgConn::close()
{
    if (nullptr != m_pg)
    {
        PQfinish(m_pg);
        m_pg = nullptr;
    }
}

// Waits until the socket is readable (or writable), the deadline passes or the wait is cancelled.
bool PgConn::waitSocket(bool forWrite, std::int64_t deadlineNs)
{
    for (;;)
    {
        const std::int64_t left = deadlineNs - nowNs();
        if (left <= 0 || (nullptr != m_cancel && m_cancel->load(std::memory_order_acquire)))
        {
            return false;
        }
        pollfd p{};
        p.fd = PQsocket(m_pg);
        p.events = forWrite ? POLLOUT : POLLIN;
        std::int64_t ms = (left + 999'999) / 1'000'000;
        ms = std::min<std::int64_t>(ms, nullptr != m_cancel ? 100 : 60'000);
        const int r = ::poll(&p, 1, static_cast<int>(ms));
        if (0 != r)
        {
            return r > 0;
        }
    }
}

bool PgConn::connect(const std::string &url, std::int64_t timeoutMs, std::string &error,
    const std::vector<std::string> &setup, std::int64_t budgetMs,
    const std::vector<std::pair<std::string, std::string>> &options)
{
    close();
    m_sqlState.clear();
    m_deadline = false;
    const std::int64_t budget = budgetMs > 0 ? budgetMs : timeoutMs;
    const std::int64_t deadline = nowNs() + budget * 1'000'000LL;
    // what is left of the budget for one setup statement (at least 1 ms: a passed deadline then fails it at once)
    auto left = [deadline] { return std::max<std::int64_t>(1, (deadline - nowNs()) / 1'000'000); };
    const bool userElsewhere = std::any_of(options.begin(), options.end(), [](const auto &o) { return "user" == o.first; });
    if (!pg::validUrl(url, userElsewhere) || !pg::tlsProblem(url).empty())
    {
        error = "the PostgreSQL URL is not valid"; // never libpq's text, which quotes it
        return false;
    }
    const std::string authority = pg::urlOption(url, "sslrootcert");
    std::vector<const char *> keys{ "dbname" };
    std::vector<const char *> values{ url.c_str() };
    for (const auto &[key, value] : options)
    {
        keys.push_back(key.c_str());
        values.push_back(value.c_str());
    }
    keys.push_back(nullptr);
    values.push_back(nullptr);
    m_pg = PQconnectStartParams(keys.data(), values.data(), 1);
    if (nullptr == m_pg || CONNECTION_BAD == PQstatus(m_pg))
    {
        error = nullptr == m_pg ? "out of memory" : connectFailure(m_pg, authority);
        close();
        return false;
    }
    PQsetNoticeReceiver(m_pg, &onNotice, nullptr);
    PostgresPollingStatusType st = PGRES_POLLING_WRITING;
    while (PGRES_POLLING_OK != st)
    {
        if (PGRES_POLLING_FAILED == st)
        {
            error = connectFailure(m_pg, authority);
            close();
            return false;
        }
        if (!waitSocket(PGRES_POLLING_WRITING == st, deadline))
        {
            error = "connect deadline (" + std::to_string(budget) + " ms) passed";
            m_deadline = true;
            close();
            return false;
        }
        st = PQconnectPoll(m_pg);
    }
    if (0 != PQsetnonblocking(m_pg, 1))
    {
        error = PQerrorMessage(m_pg);
        close();
        return false;
    }
    Result r;
    std::string why;
    if (Exec::OK != exec("SET statement_timeout = " + std::to_string(timeoutMs), {}, left(), r, why, false))
    {
        error = "SET statement_timeout: " + why;
        close();
        return false;
    }
    for (const std::string &statement : setup)
    {
        if (Exec::OK != exec(statement, {}, left(), r, why, false))
        {
            error = statement + ": " + why;
            close();
            return false;
        }
    }
    return true;
}

Exec PgConn::exec(const std::string &sql, const std::vector<std::string> &params, std::int64_t timeoutMs, Result &out,
    std::string &error, bool simple)
{
    m_sqlState.clear();
    m_deadline = false;
    const std::int64_t deadline = nowNs() + timeoutMs * 1'000'000LL;
    std::vector<const char *> values;
    for (const std::string &p : params)
    {
        values.push_back(p.c_str());
    }
    const int sent = simple ? PQsendQuery(m_pg, sql.c_str())
                            : PQsendQueryParams(m_pg, sql.c_str(), static_cast<int>(values.size()), nullptr,
                                  values.data(), nullptr, nullptr, 0);
    if (1 != sent)
    {
        error = PQerrorMessage(m_pg);
        return Exec::FAILED;
    }
    for (;;)
    {
        const int f = PQflush(m_pg);
        if (0 == f)
        {
            break;
        }
        if (f < 0 || !waitSocket(true, deadline))
        {
            error = f < 0 ? PQerrorMessage(m_pg) : "statement deadline passed while sending";
            m_deadline = f >= 0;
            close();
            return Exec::FAILED;
        }
    }
    Exec verdict = Exec::OK;
    out.reset();
    for (;;)
    {
        while (PQisBusy(m_pg))
        {
            if (!waitSocket(false, deadline))
            {
                error = "statement deadline (" + std::to_string(timeoutMs) + " ms) passed";
                m_deadline = true;
                close(); // the server's statement_timeout ends the statement on its side
                return Exec::FAILED;
            }
            if (1 != PQconsumeInput(m_pg))
            {
                error = PQerrorMessage(m_pg);
                close();
                return Exec::FAILED;
            }
        }
        PGresult *raw = PQgetResult(m_pg);
        if (nullptr == raw)
        {
            break;
        }
        Result r(raw);
        const ExecStatusType st = PQresultStatus(raw);
        if (PGRES_FATAL_ERROR == st || PGRES_BAD_RESPONSE == st || PGRES_NONFATAL_ERROR == st)
        {
            if (Exec::OK == verdict)
            {
                const char *state = PQresultErrorField(raw, PG_DIAG_SQLSTATE);
                m_sqlState = nullptr == state ? "" : state;
                verdict = "23505" == m_sqlState ? Exec::UNIQUE : Exec::FAILED;
                error = PQresultErrorMessage(raw);
                while (!error.empty() && ('\n' == error.back() || ' ' == error.back()))
                {
                    error.pop_back();
                }
            }
        }
        out = std::move(r);
    }
    if (!ok())
    {
        close();
        return Exec::FAILED;
    }
    return verdict;
}

}}
