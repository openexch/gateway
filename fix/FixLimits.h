#ifndef GATEWAY_FIX_FIX_LIMITS_H
#define GATEWAY_FIX_FIX_LIMITS_H

#include <cstdint>
#include <string>

#include <boost/asio/ip/address.hpp>

#include "gateway/common/RateLimit.h"
#include "gateway/common/SettingsReader.h"

// FixLimits - the request budgets of a FIX gateway instance, on the shared token buckets (RateLimit.h). All of them
// are per instance and in memory, like the REST surface's: across N instances a user gets N principal buckets, and
// the cluster-wide per-user limit stays the core's RATE_LIMIT.
//
//   per session    (FIX_SESSION_MSG_RATE / _BURST)  every inbound application message of one connection. One bucket
//                  per connection, owned by the connection's strand (SessionMessageBudget, not thread-safe).
//   per principal  (FIX_PRINCIPAL_RATE / _BURST)    the application messages of one userId over every connection of
//                  this instance. Taken only after the session budget admitted the message; a message the principal
//                  budget refuses gives its session token back (one refusal spends one budget, as on REST).
//   logon failures (FIX_LOGON_FAIL_RATE / _BURST)   per source address (an IPv6 source by its prefix). A Logon takes a
//                  token before its credential is checked, and a Logon that is accepted gives it back, so only
//                  refused Logons spend the budget. A Logon arriving with the budget spent is refused before any
//                  credential check: "too many logon attempts".
// Refused takes say how long until the next token. Time is the caller's monotonic milliseconds.

namespace openexchange { namespace gateway { namespace fix {

struct FixBudgetSettings
{
    Rate sessionMsgRate;
    std::int64_t sessionMsgBurst = 0;
    Rate principalRate;
    std::int64_t principalBurst = 0;
    Rate logonFailRate;
    std::int64_t logonFailBurst = 0;
    int sourceV6PrefixBits = 64;
};

inline constexpr const char *TOO_MANY_LOGONS_TEXT = "too many logon attempts";

class SessionMessageBudget
{
public:
    SessionMessageBudget(const Rate &rate, std::int64_t burst) noexcept : m_bucket(rate.count, rate.periodMs, burst) {}
    TakeResult take(std::int64_t nowMs) noexcept { return m_bucket.take(nowMs); }
    void refund() noexcept { m_bucket.refund(); }

private:
    TokenBucketMs m_bucket;
};

enum class Admission : std::uint8_t
{
    ADMITTED,
    SESSION_RATE,  // this connection's budget is spent
    PRINCIPAL_RATE // the user's budget on this instance is spent
};
const char *nameOf(Admission a) noexcept;

struct AdmitResult
{
    Admission admission = Admission::ADMITTED;
    std::int64_t retryAfterMs = 0;
};

// One per process; every I/O thread uses it (the keyed limiters lock).
class FixBudgets
{
public:
    explicit FixBudgets(FixBudgetSettings settings);

    SessionMessageBudget newSessionBudget() const noexcept
    {
        return SessionMessageBudget(m_settings.sessionMsgRate, m_settings.sessionMsgBurst);
    }

    // One inbound application message of `userId` on the connection that owns `session`.
    AdmitResult admit(SessionMessageBudget &session, std::int64_t userId, std::int64_t nowMs);

    // A Logon from `peer`: refused (not ok) when the source's failure budget is spent.
    TakeResult takeLogonAttempt(const boost::asio::ip::address &peer, std::int64_t nowMs);
    // The Logon was accepted: its token goes back (only refusals count).
    void logonAccepted(const boost::asio::ip::address &peer, std::int64_t nowMs);

    std::size_t principalKeys() { return m_principal.keys(); }
    std::size_t logonSourceKeys() { return m_logonFail.keys(); }

private:
    std::string sourceKey(const boost::asio::ip::address &peer) const;

    FixBudgetSettings m_settings;
    KeyedRateLimiter m_principal;
    KeyedRateLimiter m_logonFail;
};

}}}

#endif
