// The FIX session identity (fix/FixSessions.h) and the FIX budgets (fix/FixLimits.h).
//
// Cases:
//   fix_sessions_parse              comments, blank lines, CRLF, several pairs for one user, lookups by exact pair
//   fix_sessions_malformed_lines    every malformed line is a problem named by its line number, never by its content
//   fix_sessions_duplicate_pair     a repeated CompID pair is a problem naming both lines; another target is not
//   fix_sessions_file               a missing or unreadable file names FIX_SESSIONS_FILE and the path; an empty one
//   fix_logon_checks                accepted with the userId; unknown pair, swapped pair, wrong secret, a 554 that is
//                                   not a 32-byte base64url secret: each refused with its cause
//   fix_logon_refusal_one_text      every refusal answers the one text
//   fix_limits_session_principal    the session budget, then the user's over every session; a principal refusal gives
//                                   the session token back; users are independent; budgets refill
//   fix_limits_logon_failures       only refused logons spend the source's budget; an IPv6 source by its prefix

#include <sys/stat.h>
#include <unistd.h>

#include <cstdio>
#include <filesystem>
#include <fstream>
#include <string>
#include <vector>

#include "Check.h"
#include "FixLimits.h"
#include "FixSessions.h"
#include "gateway/common/Crypto.h"

using namespace openexchange::gateway;

namespace {

const std::string SECRET_A = crypto::base64UrlEncode(std::string(32, '\x11')); // 43 characters
const std::string SECRET_B = crypto::base64UrlEncode(std::string(48, '\x22'));

std::string line(const std::string &sender, const std::string &target, std::int64_t userId, const std::string &secret)
{
    return "v1:" + sender + ":" + target + ":" + std::to_string(userId) + ":sha256:" +
        crypto::hex(crypto::view(crypto::sha256(secret)));
}

bool anyContains(const std::vector<std::string> &errors, const std::string &text)
{
    for (const std::string &e : errors)
    {
        if (e.find(text) != std::string::npos)
        {
            return true;
        }
    }
    return false;
}

Rate rate(std::int64_t count, std::int64_t periodMs)
{
    Rate r;
    r.count = count;
    r.periodMs = periodMs;
    r.text = std::to_string(count) + "/" + std::to_string(periodMs) + "ms";
    return r;
}

boost::asio::ip::address addr(const char *text)
{
    return boost::asio::ip::make_address(text);
}

}

TEST(fix_sessions_parse)
{
    const std::string text = "# the FIX sessions of this gateway\n\n" + line("CLIENT1", "OEXCH", 42, SECRET_A) + "\r\n" +
        line("CLIENT1-B", "OEXCH", 42, SECRET_B) + "\n" + line("CLIENT2", "OEXCH", 7, SECRET_B);
    fix::FixSessionTable table;
    std::vector<std::string> errors;
    fix::parseFixSessions(text, "FIX_SESSIONS_FILE test", table, errors);
    CHECK_MSG(errors.empty(), errors.empty() ? "" : errors.front());
    CHECK(3 == table.size());
    const auto *e = table.find("CLIENT1", "OEXCH");
    CHECK(nullptr != e && 42 == e->userId && 3 == e->line);
    CHECK(nullptr != table.find("CLIENT1-B", "OEXCH"));
    CHECK(nullptr == table.find("OEXCH", "CLIENT1"));
    CHECK(nullptr == table.find("client1", "OEXCH"));
    CHECK(nullptr == table.find("CLIENT1", "OEXCH "));
}

TEST(fix_sessions_malformed_lines)
{
    const std::string digest = crypto::hex(crypto::view(crypto::sha256(SECRET_A)));
    struct Bad
    {
        std::string text;
        std::string rule;
    };
    const std::vector<Bad> bad = {
        { "v1:C:T:1:sha256", "six fields" },
        { "v1:C:T:1:sha256:" + digest + ":extra", "six fields" },
        { "C:T:1:sha256:" + digest, "six fields" },
        { "v2:C:T:1:sha256:" + digest, "format version must be v1" },
        { "V1:C:T:1:sha256:" + digest, "format version must be v1" },
        { "v1::T:1:sha256:" + digest, "SenderCompID and TargetCompID" },
        { "v1:C::1:sha256:" + digest, "SenderCompID and TargetCompID" },
        { "v1:C D:T:1:sha256:" + digest, "SenderCompID and TargetCompID" },
        { "v1:C\x7f:T:1:sha256:" + digest, "SenderCompID and TargetCompID" },
        { "v1:C:T:0:sha256:" + digest, "userId must be a positive integer" },
        { "v1:C:T:-5:sha256:" + digest, "userId must be a positive integer" },
        { "v1:C:T:abc:sha256:" + digest, "userId must be a positive integer" },
        { "v1:C:T:99999999999999999999:sha256:" + digest, "userId must be a positive integer" },
        { "v1:C:T:1:ed25519:" + digest, "credential kind must be sha256" },
        { "v1:C:T:1:SHA256:" + digest, "credential kind must be sha256" },
        { "v1:C:T:1:sha256:" + digest.substr(1), "64 lowercase hex digits" },
        { "v1:C:T:1:sha256:" + digest + "0", "64 lowercase hex digits" },
        { "v1:C:T:1:sha256:" + std::string(64, 'A'), "64 lowercase hex digits" },
        { "v1:C:T:1:sha256:" + std::string(64, 'g'), "64 lowercase hex digits" },
        { " v1:C:T:1:sha256:" + digest, "format version must be v1" },
        { "v1:C:T:1:sha256:" + digest + " ", "64 lowercase hex digits" },
    };
    for (const Bad &b : bad)
    {
        fix::FixSessionTable table;
        std::vector<std::string> errors;
        const std::string text = "# header\n" + line("GOOD", "OEXCH", 1, SECRET_A) + "\n" + b.text + "\n";
        fix::parseFixSessions(text, "FIX_SESSIONS_FILE f", table, errors);
        CHECK_MSG(1 == errors.size(), b.text);
        if (1 != errors.size())
        {
            continue;
        }
        CHECK_MSG(errors[0].find("FIX_SESSIONS_FILE f line 3: ") == 0, errors[0]);
        CHECK_MSG(errors[0].find(b.rule) != std::string::npos, errors[0] + " (want " + b.rule + ")");
        CHECK_MSG(errors[0].find(digest.substr(0, 16)) == std::string::npos, "content in the problem: " + errors[0]);
        CHECK(1 == table.size());
    }
    fix::FixSessionTable empty;
    std::vector<std::string> errors;
    fix::parseFixSessions("# only comments\n\n", "FIX_SESSIONS_FILE f", empty, errors);
    CHECK(1 == errors.size() && anyContains(errors, "holds no session entry"));
}

TEST(fix_sessions_duplicate_pair)
{
    fix::FixSessionTable table;
    std::vector<std::string> errors;
    const std::string text = line("CLIENT1", "OEXCH", 1, SECRET_A) + "\n" + line("CLIENT1", "OEXCH2", 1, SECRET_A) +
        "\n" + line("CLIENT1", "OEXCH", 2, SECRET_B) + "\n";
    fix::parseFixSessions(text, "FIX_SESSIONS_FILE f", table, errors);
    CHECK_MSG(1 == errors.size() && anyContains(errors, "line 3: the CompID pair is listed twice (first on line 1)"),
        "repeated CompID pair accepted");
    // the first entry stands: the later line neither replaced it nor added a second
    const fix::LogonCheck first = table.checkLogon("CLIENT1", "OEXCH", SECRET_A);
    CHECK_MSG(first.accepted && 1 == first.userId, "repeated CompID pair accepted: the later line replaced the first");
    CHECK(2 == table.size());
}

TEST(fix_sessions_file)
{
    std::vector<std::string> errors;
    fix::loadFixSessions("/nonexistent/fix-sessions", errors);
    CHECK(1 == errors.size() && anyContains(errors, "FIX_SESSIONS_FILE: cannot read /nonexistent/fix-sessions: "));

    char dir[] = "/tmp/gw-fix-sessions-XXXXXX";
    CHECK(nullptr != mkdtemp(dir));
    const std::string path = std::string(dir) + "/sessions";
    {
        std::ofstream out(path);
        out << line("CLIENT1", "OEXCH", 9, SECRET_A) << "\n";
    }
    errors.clear();
    const fix::FixSessionTable table = fix::loadFixSessions(path, errors);
    CHECK(errors.empty() && 1 == table.size());
    CHECK(table.checkLogon("CLIENT1", "OEXCH", SECRET_A).accepted);
    if (0 != geteuid()) // root reads a file whatever its mode
    {
        chmod(path.c_str(), 0);
        errors.clear();
        fix::loadFixSessions(path, errors);
        CHECK(1 == errors.size() && anyContains(errors, "FIX_SESSIONS_FILE: cannot read " + path + ": "));
    }
    chmod(path.c_str(), 0600);
    {
        std::ofstream out(path, std::ios::trunc);
    }
    errors.clear();
    fix::loadFixSessions(path, errors);
    CHECK(1 == errors.size() && anyContains(errors, "holds no session entry"));
    std::filesystem::remove_all(dir);
}

TEST(fix_logon_checks)
{
    fix::FixSessionTable table;
    std::vector<std::string> errors;
    fix::parseFixSessions(line("CLIENT1", "OEXCH", 42, SECRET_A) + "\n" + line("CLIENT2", "OEXCH", 7, SECRET_B),
        "FIX_SESSIONS_FILE f", table, errors);
    CHECK(errors.empty());
    const fix::LogonCheck ok = table.checkLogon("CLIENT1", "OEXCH", SECRET_A);
    CHECK(ok.accepted && 42 == ok.userId && fix::LogonRefusal::NONE == ok.cause);
    const fix::LogonCheck ok2 = table.checkLogon("CLIENT2", "OEXCH", SECRET_B);
    CHECK(ok2.accepted && 7 == ok2.userId);

    struct Bad
    {
        std::string sender, target, password;
        fix::LogonRefusal cause;
    };
    const std::vector<Bad> bad = {
        { "CLIENT1", "OEXCH", SECRET_B, fix::LogonRefusal::BAD_PASSWORD },
        { "CLIENT2", "OEXCH", SECRET_A, fix::LogonRefusal::BAD_PASSWORD },
        { "CLIENT3", "OEXCH", SECRET_A, fix::LogonRefusal::UNKNOWN_PAIR },
        { "OEXCH", "CLIENT1", SECRET_A, fix::LogonRefusal::UNKNOWN_PAIR },
        { "CLIENT1", "OEXCH2", SECRET_A, fix::LogonRefusal::UNKNOWN_PAIR },
        { "CLIENT1", "OEXCH", "", fix::LogonRefusal::PASSWORD_FORM },
        { "CLIENT1", "OEXCH", crypto::base64UrlEncode(std::string(31, '\x11')), fix::LogonRefusal::PASSWORD_FORM },
        { "CLIENT1", "OEXCH", SECRET_A + "=", fix::LogonRefusal::PASSWORD_FORM },
        { "CLIENT1", "OEXCH", std::string(43, '+'), fix::LogonRefusal::PASSWORD_FORM },
        { "CLIENT1", "OEXCH", SECRET_A.substr(0, 42) + " ", fix::LogonRefusal::PASSWORD_FORM },
        { "CLIENT1", "OEXCH", crypto::hex(crypto::view(crypto::sha256(SECRET_A))) + "!", fix::LogonRefusal::PASSWORD_FORM },
    };
    for (const Bad &b : bad)
    {
        const fix::LogonCheck c = table.checkLogon(b.sender, b.target, b.password);
        CHECK_MSG(!c.accepted && 0 == c.userId, b.sender + "/" + b.target);
        CHECK_MSG(b.cause == c.cause, std::string(fix::nameOf(c.cause)) + " for " + b.sender + "/" + b.target);
    }
    // the file holds the digest, not the secret: offering the digest itself is refused
    const std::string digestHex = crypto::hex(crypto::view(crypto::sha256(SECRET_A)));
    CHECK(!table.checkLogon("CLIENT1", "OEXCH", digestHex).accepted);
}

TEST(fix_logon_refusal_one_text)
{
    fix::FixSessionTable table;
    std::vector<std::string> errors;
    fix::parseFixSessions(line("CLIENT1", "OEXCH", 42, SECRET_A), "FIX_SESSIONS_FILE f", table, errors);
    const std::vector<fix::LogonCheck> refusals = { table.checkLogon("CLIENT1", "OEXCH", SECRET_B),
        table.checkLogon("NOBODY", "OEXCH", SECRET_A), table.checkLogon("CLIENT1", "OEXCH", "short") };
    for (const fix::LogonCheck &c : refusals)
    {
        CHECK(!c.accepted);
        CHECK_MSG(std::string(fix::LOGON_REFUSED_TEXT) == fix::logonRefusalText(c),
            std::string("logon refusal names the cause: ") + fix::logonRefusalText(c));
    }
    CHECK(std::string("logon refused") == fix::LOGON_REFUSED_TEXT);
}

TEST(fix_limits_session_principal)
{
    fix::FixBudgetSettings s;
    s.sessionMsgRate = rate(10, 1000); // one token per 100 ms
    s.sessionMsgBurst = 3;
    s.principalRate = rate(10, 1000);
    s.principalBurst = 5;
    s.logonFailRate = rate(1, 1000);
    s.logonFailBurst = 1;
    fix::FixBudgets budgets(s);
    fix::SessionMessageBudget a = budgets.newSessionBudget(); // user 42
    fix::SessionMessageBudget b = budgets.newSessionBudget(); // user 42, a second connection
    fix::SessionMessageBudget c = budgets.newSessionBudget(); // user 7
    const std::int64_t t = 1'000'000;
    for (int i = 0; i < 3; ++i)
    {
        CHECK(fix::Admission::ADMITTED == budgets.admit(a, 42, t).admission);
    }
    const fix::AdmitResult sessionFull = budgets.admit(a, 42, t);
    CHECK(fix::Admission::SESSION_RATE == sessionFull.admission && sessionFull.retryAfterMs > 0);
    // the second connection of the user has its own session budget, but shares the user's: 2 left of 5
    CHECK(fix::Admission::ADMITTED == budgets.admit(b, 42, t).admission);
    CHECK(fix::Admission::ADMITTED == budgets.admit(b, 42, t).admission);
    const fix::AdmitResult userFull = budgets.admit(b, 42, t);
    CHECK(fix::Admission::PRINCIPAL_RATE == userFull.admission && userFull.retryAfterMs > 0);
    // the refused message gave b's session token back: b still holds one, though the user holds none
    CHECK(fix::Admission::PRINCIPAL_RATE == budgets.admit(b, 42, t).admission);
    CHECK(fix::Admission::PRINCIPAL_RATE == budgets.admit(b, 42, t).admission);
    // another user is not affected
    for (int i = 0; i < 3; ++i)
    {
        CHECK(fix::Admission::ADMITTED == budgets.admit(c, 7, t).admission);
    }
    // 100 ms later one token is back in each bucket
    CHECK(fix::Admission::ADMITTED == budgets.admit(b, 42, t + 100).admission);
    CHECK(fix::Admission::PRINCIPAL_RATE == budgets.admit(b, 42, t + 100).admission);
    CHECK(fix::Admission::ADMITTED == budgets.admit(a, 42, t + 300).admission);
    CHECK(std::string("PRINCIPAL_RATE") == fix::nameOf(fix::Admission::PRINCIPAL_RATE));
}

TEST(fix_limits_logon_failures)
{
    fix::FixBudgetSettings s;
    s.sessionMsgRate = rate(1, 1000);
    s.sessionMsgBurst = 1;
    s.principalRate = rate(1, 1000);
    s.principalBurst = 1;
    s.logonFailRate = rate(1, 60'000);
    s.logonFailBurst = 2;
    s.sourceV6PrefixBits = 64;
    fix::FixBudgets budgets(s);
    const std::int64_t t = 5'000'000;
    const auto v4 = addr("192.0.2.10");
    // two refused logons spend the budget; the third is refused before any credential check
    CHECK(budgets.takeLogonAttempt(v4, t).ok);
    CHECK(budgets.takeLogonAttempt(v4, t).ok);
    const TakeResult third = budgets.takeLogonAttempt(v4, t);
    CHECK(!third.ok && third.retryAfterMs > 0);
    // another source is not affected; an IPv4-mapped IPv6 peer is the same IPv4 source
    CHECK(budgets.takeLogonAttempt(addr("192.0.2.11"), t).ok);
    CHECK(!budgets.takeLogonAttempt(addr("::ffff:192.0.2.10"), t).ok);
    // accepted logons give their token back: any number of them from one source
    const auto ok = addr("198.51.100.1");
    for (int i = 0; i < 10; ++i)
    {
        CHECK(budgets.takeLogonAttempt(ok, t).ok);
        budgets.logonAccepted(ok, t);
    }
    // an IPv6 source is its /64
    CHECK(budgets.takeLogonAttempt(addr("2001:db8:1:2::1"), t).ok);
    CHECK(budgets.takeLogonAttempt(addr("2001:db8:1:2::ffff"), t).ok);
    CHECK(!budgets.takeLogonAttempt(addr("2001:db8:1:2:aaaa::1"), t).ok);
    CHECK(budgets.takeLogonAttempt(addr("2001:db8:1:3::1"), t).ok);
    // a minute later one attempt is back
    CHECK(budgets.takeLogonAttempt(v4, t + 60'000).ok);
    CHECK(!budgets.takeLogonAttempt(v4, t + 60'000).ok);
    CHECK(std::string("too many logon attempts") == fix::TOO_MANY_LOGONS_TEXT);
}
