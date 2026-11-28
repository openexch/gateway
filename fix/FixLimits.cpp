#include "FixLimits.h"

namespace openexchange { namespace gateway { namespace fix {

const char *nameOf(Admission a) noexcept
{
    switch (a)
    {
    case Admission::ADMITTED:
        return "ADMITTED";
    case Admission::SESSION_RATE:
        return "SESSION_RATE";
    case Admission::PRINCIPAL_RATE:
        return "PRINCIPAL_RATE";
    }
    return "UNKNOWN";
}

FixBudgets::FixBudgets(FixBudgetSettings settings) :
    m_settings(std::move(settings)), m_principal(m_settings.principalRate, m_settings.principalBurst),
    m_logonFail(m_settings.logonFailRate, m_settings.logonFailBurst)
{
}

AdmitResult FixBudgets::admit(SessionMessageBudget &session, std::int64_t userId, std::int64_t nowMs)
{
    const TakeResult s = session.take(nowMs);
    if (!s.ok)
    {
        return AdmitResult{ Admission::SESSION_RATE, s.retryAfterMs };
    }
    const TakeResult p = m_principal.take(std::to_string(userId), nowMs);
    if (!p.ok)
    {
        session.refund();
        return AdmitResult{ Admission::PRINCIPAL_RATE, p.retryAfterMs };
    }
    return AdmitResult{};
}

std::string FixBudgets::sourceKey(const boost::asio::ip::address &peer) const
{
    return budgetKey(normalized(peer).to_string(), m_settings.sourceV6PrefixBits);
}

TakeResult FixBudgets::takeLogonAttempt(const boost::asio::ip::address &peer, std::int64_t nowMs)
{
    return m_logonFail.take(sourceKey(peer), nowMs);
}

void FixBudgets::logonAccepted(const boost::asio::ip::address &peer, std::int64_t nowMs)
{
    m_logonFail.refund(sourceKey(peer), nowMs);
}

}}}
