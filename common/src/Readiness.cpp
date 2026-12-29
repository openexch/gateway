#include "gateway/common/Readiness.h"

#include <string_view>

#include "gateway/common/Wire.h"

namespace openexchange { namespace gateway {

namespace {

bool fresh(std::int64_t lastNs, std::int64_t nowNs, std::int64_t boundMs)
{
    return lastNs >= 0 && nowNs - lastNs <= boundMs * 1'000'000LL;
}

Condition coreVersion(const Status &s)
{
    Condition c{ condition::CORE_VERSION, s.coreUnknownVersion < 0 };
    if (!c.ok)
    {
        c.detail = "the core sends money schema version " + std::to_string(s.coreUnknownVersion) +
            ", this build reads version " + std::to_string(wire::MONEY_SCHEMA_VERSION) + " only";
    }
    return c;
}

Condition gateOpen(const Status &s)
{
    const bool checking = !s.gateOpen && s.startCheckMs >= 0;
    Condition c{ condition::GATE_OPEN, s.gateOpen || (checking && s.startCheckMs < START_CHECK_QUIET_MS) };
    if (!c.ok && checking)
    {
        // the gate does not say which of the two it is
        c.detail = "the core has been checking itself after a restart or a leader change, or waiting for an operator to "
            "open it, for " + std::to_string(s.startCheckMs) + " ms";
    }
    return c;
}

Condition matchVersion(const Status &s)
{
    Condition c{ condition::MATCH_VERSION, s.mdUnknownVersion < 0 };
    if (!c.ok)
    {
        c.detail = "the matching engine sends order schema version " + std::to_string(s.mdUnknownVersion) +
            ", which this build does not read";
    }
    return c;
}

}

std::vector<Condition> gatewayReadyConditions(const Status &s, std::int64_t nowNs, const GatewayReadyBounds &bounds)
{
    return {
        { condition::DRIVER_CONNECTED, s.driverConnected },
        { condition::STORAGE_SPACE, !s.storageStarved },
        { condition::SESSION_CONNECTED, s.connected },
        { condition::SESSION_REGISTERED, s.registered },
        coreVersion(s),
        { condition::CONFIG_LOADED, s.configLoaded },
        gateOpen(s),
        { condition::KEEPALIVE_FRESH, fresh(s.lastKeepaliveOfferNs, nowNs, bounds.readyStaleMs) },
        { condition::TIMEOUT_STREAK, static_cast<std::int64_t>(s.timeoutStreak) < bounds.timeoutStreak },
        { condition::PUBLIC_LISTENER, s.publicListenerAccepting },
    };
}

std::vector<Condition> gatewaySessionConditions(const Status &s)
{
    return {
        { condition::DRIVER_CONNECTED, s.driverConnected },
        { condition::SESSION_CONNECTED, s.connected },
        { condition::SESSION_REGISTERED, s.registered },
        coreVersion(s),
    };
}

std::vector<Condition> streamReadyConditions(const Status &s, std::int64_t nowNs, const StreamReadyBounds &bounds)
{
    return {
        { condition::DRIVER_CONNECTED, s.driverConnected },
        { condition::SESSION_REGISTERED, s.registered },
        coreVersion(s),
        { condition::EVENT_GAP, !s.gapOpen },
        { condition::HEAD_PROBE_FRESH, fresh(s.lastHeadProbeNs, nowNs, bounds.readyStaleMs) },
        { condition::WS_LISTENER, s.wsListenerAccepting },
    };
}

std::vector<Condition> projectorReadyConditions(const Status &s, std::int64_t nowNs, const ProjectorReadyBounds &bounds)
{
    return {
        { condition::DRIVER_CONNECTED, s.driverConnected },
        { condition::LEASE_HELD, s.leaseHeld },
        { condition::SESSION_REGISTERED, s.registered },
        coreVersion(s),
        { condition::HEAD_PROBE_FRESH, fresh(s.lastHeadProbeNs, nowNs, bounds.headFreshMs) },
        { condition::NOT_HALTED, !s.halted },
        { condition::BEAT_FRESH, s.lastBeatNs >= 0 && nowNs - s.lastBeatNs < bounds.readyLagMs * 1'000'000LL },
    };
}

const char *nameOf(MdBookState state) noexcept
{
    switch (state)
    {
        case MdBookState::NOT_SERVED: return "not_served";
        case MdBookState::FRESH: return "fresh";
        case MdBookState::NO_SNAPSHOT: return "no_snapshot";
        case MdBookState::BROKEN: return "broken";
        case MdBookState::STALE: break;
    }
    return "stale";
}

bool mdEgressFresh(std::int64_t lastMeFrameNs, std::int64_t nowNs, const MarketDataReadyBounds &bounds) noexcept
{
    return lastMeFrameNs >= 0 && nowNs - lastMeFrameNs < bounds.egressStaleMs * 1'000'000LL;
}

bool mdBookRequired(const MdMarketStatus &m) noexcept
{
    return m.expected || (m.added && m.everSnapshot);
}

MdBookState mdBookState(const MdMarketStatus &m, std::int64_t nowNs, const MarketDataReadyBounds &bounds) noexcept
{
    if (!m.expected && !m.added)
    {
        return MdBookState::NOT_SERVED;
    }
    if (m.lastFullBookNs < 0)
    {
        return MdBookState::NO_SNAPSHOT;
    }
    if (!m.ladderOk)
    {
        return MdBookState::BROKEN;
    }
#ifdef MD_NC_EMPTY_NEVER_STALE
    if (m.empty)
    {
        return MdBookState::FRESH; // control build only (never published): an empty book needs no frame of its own
    }
#endif
    return nowNs - m.lastFullBookNs < bounds.bookStaleMs * 1'000'000LL ? MdBookState::FRESH : MdBookState::STALE;
}

namespace {

bool mdSession(const Status &s, std::int64_t nowNs, const MarketDataReadyBounds &bounds)
{
    return s.mdSessionUp && mdEgressFresh(s.mdLastMeFrameNs, nowNs, bounds);
}

Condition booksFresh(const Status &s, std::int64_t nowNs, const MarketDataReadyBounds &bounds)
{
    Condition c{ condition::BOOK_FRESH, false };
    bool any = false;
    int doubted = 0;
    for (std::size_t i = 0; i < s.mdMarkets.size(); ++i)
    {
        const MdMarketStatus &m = s.mdMarkets[i];
#ifdef MD_NC_SEEN_MARKETS
        // control build only (never published): judged on the markets seen so far
        any = true;
        if (m.lastFullBookNs < 0)
        {
            continue;
        }
#endif
        if (!mdBookRequired(m))
        {
            continue;
        }
        any = true;
        if (MdBookState::FRESH != mdBookState(m, nowNs, bounds))
        {
            return c;
        }
        if (0 == doubted && m.inDoubt)
        {
            doubted = static_cast<int>(i) + 1;
        }
    }
    c.ok = any && 0 == doubted; // an empty expected set is refused by the settings; never ready on it
    if (0 != doubted)
    {
        c.detail = "a market data frame could not be read, and market " + std::to_string(doubted) +
            " has had no full book since";
    }
    return c;
}

}

std::vector<Condition> marketDataReadyConditions(const Status &s, std::int64_t nowNs, const MarketDataReadyBounds &bounds)
{
#ifdef MD_NC_READY_LIVENESS
    (void)s, (void)nowNs, (void)bounds;
    return { { "process", true } }; // control build only (never published): ready is process liveness
#endif
    return {
        { condition::DRIVER_CONNECTED, s.driverConnected },
        { condition::ME_SESSION, mdSession(s, nowNs, bounds) },
        matchVersion(s),
        booksFresh(s, nowNs, bounds),
        { condition::JOURNAL_ATTACHED, s.mdJournalAttached },
        { condition::JOURNAL_FRESH, s.mdJournalFresh },
        { condition::HISTORY_WRITABLE, s.mdHistoryWritable },
        { condition::NO_HALT, !s.mdHalted },
        { condition::CLIENTS_SERVED, s.mdClientsServed },
    };
}

std::vector<Condition> marketDataBookConditions(const Status &s, std::int64_t nowNs, const MarketDataReadyBounds &bounds)
{
#ifdef MD_NC_READY_LIVENESS
    (void)s, (void)nowNs, (void)bounds;
    return { { "process", true } }; // control build only (never published): ready is process liveness
#endif
    return {
        { condition::ME_SESSION, mdSession(s, nowNs, bounds) },
        matchVersion(s),
        booksFresh(s, nowNs, bounds),
        { condition::CLIENTS_SERVED, s.mdClientsServed },
    };
}

std::vector<Condition> marketDataSessionConditions(const Status &s, std::int64_t nowNs, const MarketDataReadyBounds &bounds)
{
    return { { condition::ME_SESSION, mdSession(s, nowNs, bounds) }, matchVersion(s) };
}

std::vector<Condition> gatewayEdgeConditions(const Status &s, std::int64_t nowNs, const GatewayReadyBounds &bounds)
{
    std::vector<Condition> out;
    for (const Condition &c : gatewayReadyConditions(s, nowNs, bounds))
    {
#ifndef GW_NC_EDGE_GATE
        if (std::string_view(condition::GATE_OPEN) == c.name)
        {
            continue; // global: never a reason to take one backend out (Readiness.h)
        }
#endif
        out.push_back(c);
    }
    return out;
}

std::vector<Condition> streamEdgeConditions(const Status &s, std::int64_t nowNs, const StreamReadyBounds &bounds)
{
    return streamReadyConditions(s, nowNs, bounds);
}

std::vector<Condition> marketDataEdgeConditions(const Status &s, std::int64_t nowNs, const MarketDataReadyBounds &bounds)
{
#ifdef GW_NC_EDGE_BOOK
    return { { condition::DRIVER_CONNECTED, s.driverConnected }, { condition::ME_SESSION, mdSession(s, nowNs, bounds) },
        booksFresh(s, nowNs, bounds) };
#else
    return { { condition::DRIVER_CONNECTED, s.driverConnected }, { condition::ME_SESSION, mdSession(s, nowNs, bounds) },
        matchVersion(s) };
#endif
}

std::vector<std::string> failing(const std::vector<Condition> &conditions)
{
    std::vector<std::string> out;
    for (const Condition &c : conditions)
    {
        if (!c.ok)
        {
            out.emplace_back(c.name);
        }
    }
    return out;
}

}}
