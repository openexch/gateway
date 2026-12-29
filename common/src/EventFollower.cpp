#include "gateway/common/EventFollower.h"

#include <algorithm>
#include <cinttypes>
#include <limits>

namespace openexchange { namespace gateway { namespace follow {

namespace rt = cluster_tools::runtime;

namespace {

constexpr std::int64_t MS = 1'000'000LL;

}

const char *nameOf(GapReason reason) noexcept
{
    switch (reason)
    {
        case GapReason::EVENT_GAP: return "EVENT_GAP";
        case GapReason::LEADER_CHANGE: return "LEADER_CHANGE";
        case GapReason::SESSION_LOST: return "SESSION_LOST";
    }
    return "?";
}

EventFollower::EventFollower(EventFollowerSettings settings, QueryPort &queries, EventFollowerListener &listener,
    rt::LogRing *log, EventFollowerStats *stats) :
    m_settings(settings), m_queries(queries), m_listener(listener), m_log(log),
    m_stats(nullptr == stats ? m_ownStats : *stats)
{
}

std::int64_t EventFollower::windowFirstSeq() const noexcept
{
    return m_window.empty() ? m_watermark + 1 : m_window.front().eventSeq;
}

void EventFollower::publishStats() noexcept
{
    m_stats.watermark.store(m_watermark, std::memory_order_relaxed);
    m_stats.windowFirstSeq.store(windowFirstSeq(), std::memory_order_relaxed);
}

// ================================================================ the core session

EventFollower::Registration EventFollower::onRegistered(std::uint64_t sessionEpoch, std::int64_t leadershipTermId)
{
    Registration r;
    if (!m_registeredOnce)
    {
        m_registeredOnce = true;
        m_epoch = sessionEpoch;
        m_term = leadershipTermId;
        m_lastProbeSentNs = -1; // the first head probe now: it sets the watermark
        return r;
    }
    r.first = false;
    r.reason = sessionEpoch != m_epoch ? GapReason::SESSION_LOST : GapReason::LEADER_CHANGE;
    m_epoch = sessionEpoch;
    m_term = leadershipTermId;
    if (m_watermark >= 0)
    {
        openGap(r.reason);
    }
    return r;
}

void EventFollower::sawSeq(std::int64_t eventSeq, bool live)
{
    // a reply names the head as of its own place in the queue: every event up to it should have arrived before it
    const bool hole = m_seenSeq >= 0 && eventSeq > m_seenSeq + (live ? 1 : 0);
    // the first eventSeq known: nothing before it could show a loss, so whatever was received before it may miss frames
    const bool first = m_seenSeq < 0 && eventSeq >= 0;
    m_seenSeq = std::max(m_seenSeq, eventSeq);
    if (hole || first)
    {
        m_listener.onHole();
    }
}

void EventFollower::onLiveOrderEvent(const wire::OrderEvent &event, std::int64_t)
{
    sawSeq(event.eventSeq, true);
    if (m_watermark < 0)
    {
        if (static_cast<std::int64_t>(m_initBuffer.size()) < m_settings.gapBufferEvents)
        {
            m_initBuffer.push_back(event); // before the first head probe: kept, sorted out when the watermark is known
        }
        return;
    }
    if (m_gap.open)
    {
        if (event.eventSeq > m_watermark)
        {
            m_gap.buffer.emplace(event.eventSeq, event);
            if (static_cast<std::int64_t>(m_gap.buffer.size()) > m_settings.gapBufferEvents)
            {
                overrun(m_gap.buffer.rbegin()->first, m_gap.reason);
            }
        }
        return;
    }
    if (event.eventSeq <= m_watermark)
    {
        return; // already held (a replay page delivered it first)
    }
    if (event.eventSeq == m_watermark + 1)
    {
        acceptInOrder(event);
        return;
    }
#ifdef GW_NC_NO_REPLAY
    // test-only control: a hole is skipped, never replayed
    m_watermark = event.eventSeq - 1;
    acceptInOrder(event);
    return;
#else
    openGap(GapReason::EVENT_GAP);
    m_gap.buffer.emplace(event.eventSeq, event);
#endif
}

bool EventFollower::onOutcome(const session::Outcome &o, std::int64_t nowNs)
{
    const auto it = m_outstanding.find(o.ticket);
    if (it == m_outstanding.end())
    {
        return false;
    }
    const Kind kind = it->second;
    m_outstanding.erase(it);
    const auto *events = std::get_if<session::EventsReply>(&o.reply);
    if (session::OutcomeKind::REPLY != o.kind || nullptr == events)
    {
        m_stats.queryFailures.fetch_add(1, std::memory_order_relaxed);
        logLine(rt::LogLevel::WARN, nowNs, "%s: a %s query ended %s; asked again", m_settings.logName,
            Kind::PROBE == kind ? "head probe" : "replay",
            session::OutcomeKind::REPLY == o.kind ? "with a reject" : session::nameOf(o.kind));
        retryLater(kind);
        return true;
    }
    sawSeq(events->end.lastSeq, false);
    switch (kind)
    {
        case Kind::PROBE:
            onProbeReply(*events, nowNs);
            break;
        case Kind::REPLAY:
            onEventsReply(*events, nowNs);
            break;
        case Kind::BACKFILL:
            onBackfillReply(*events);
            break;
    }
    return true;
}

void EventFollower::retryLater(Kind kind)
{
    switch (kind)
    {
        case Kind::PROBE:
            m_probeInFlight = false;
            if (m_watermark < 0)
            {
                m_lastProbeSentNs = -1; // the first probe sets the watermark and everything waits on it: at once
            }
            break;
        case Kind::REPLAY:
            m_gap.inFlight = false; // doWork asks again while the gap is open
            break;
        case Kind::BACKFILL:
            m_backfill.inFlight = false;
            break;
    }
}

// ================================================================ the window and gaps

void EventFollower::append(const wire::OrderEvent &event)
{
    m_window.push_back(event);
    m_watermark = event.eventSeq;
    while (static_cast<std::int64_t>(m_window.size()) > m_settings.eventWindow)
    {
        m_evictedMaxPosition = std::max(m_evictedMaxPosition, m_window.front().logPosition);
        m_window.pop_front();
    }
}

void EventFollower::acceptInOrder(const wire::OrderEvent &event)
{
    append(event);
    m_listener.onInOrder(event);
}

void EventFollower::openGap(GapReason reason)
{
    if (m_gap.open)
    {
        if (GapReason::EVENT_GAP == m_gap.reason)
        {
            m_gap.reason = reason; // a seam names the gap it widened
        }
        return;
    }
    m_gap.open = true;
    m_gap.reason = reason;
    m_gap.inFlight = false;
    m_gap.targetSeq = std::numeric_limits<std::int64_t>::max(); // closed only after a reply names the core's head
    m_stats.gaps.fetch_add(1, std::memory_order_relaxed);
}

void EventFollower::drainBuffer()
{
    while (!m_gap.buffer.empty())
    {
        const auto it = m_gap.buffer.begin();
        if (it->first <= m_watermark)
        {
            m_gap.buffer.erase(it);
        }
        else if (it->first == m_watermark + 1)
        {
            acceptInOrder(it->second);
            m_gap.buffer.erase(it);
        }
        else
        {
            break;
        }
    }
}

void EventFollower::closeGapIfDone()
{
    if (m_gap.open && m_watermark >= m_gap.targetSeq && m_gap.buffer.empty())
    {
        m_gap.open = false;
        m_listener.onCaughtUp();
    }
}

void EventFollower::onProbeReply(const session::EventsReply &r, std::int64_t nowNs)
{
    m_probeInFlight = false;
    m_lastProbeAnswerNs = nowNs;
    m_coreLastSeq = r.end.lastSeq;
    m_coreFirstAvailable = r.end.firstAvailableSeq;
    if (m_watermark < 0)
    {
        m_watermark = r.end.lastSeq;
        logLine(rt::LogLevel::INFO, nowNs, "%s: watermark %" PRId64 " from the first head probe (the core's ring holds "
            "%" PRId64 "..%" PRId64 ")", m_settings.logName, m_watermark, r.end.firstAvailableSeq, r.end.lastSeq);
        for (const wire::OrderEvent &e : m_initBuffer)
        {
            if (e.eventSeq > m_watermark)
            {
                m_gap.buffer.emplace(e.eventSeq, e);
            }
            else
            {
                // at or below the watermark: never in the window, so a span of the log that reaches it is incomplete
                m_evictedMaxPosition = std::max(m_evictedMaxPosition, e.logPosition);
            }
        }
        m_initBuffer.clear();
        drainBuffer();
        if (!m_gap.buffer.empty())
        {
            openGap(GapReason::EVENT_GAP);
        }
        else
        {
            m_listener.onCaughtUp(); // whatever waited for the watermark goes on now
        }
        return;
    }
    if (!m_gap.open && r.end.lastSeq > m_watermark)
    {
        logLine(rt::LogLevel::WARN, nowNs, "%s: the head probe reports eventSeq %" PRId64 " above the watermark %" PRId64
            ": replaying", m_settings.logName, r.end.lastSeq, m_watermark);
#ifndef GW_NC_NO_REPLAY
        openGap(GapReason::EVENT_GAP);
#endif
    }
}

void EventFollower::onEventsReply(const session::EventsReply &r, std::int64_t nowNs)
{
    m_gap.inFlight = false;
    m_stats.replayPages.fetch_add(1, std::memory_order_relaxed);
    m_coreLastSeq = r.end.lastSeq;
    m_coreFirstAvailable = r.end.firstAvailableSeq;
    if (!m_gap.open)
    {
        return;
    }
    if ((0 == r.end.count && r.end.firstAvailableSeq > m_watermark + 1) || r.end.nextFromSeq > r.end.lastSeq)
    {
        logLine(rt::LogLevel::WARN, nowNs, "%s: overrun: the core's ring holds %" PRId64 "..%" PRId64
            " and the watermark is %" PRId64 " (%s): %s", m_settings.logName, r.end.firstAvailableSeq, r.end.lastSeq,
            m_watermark, nameOf(m_gap.reason), m_settings.overrunConsequence);
        overrun(r.end.lastSeq, m_gap.reason);
        return;
    }
    for (const wire::OrderEvent &e : r.events)
    {
        if (e.eventSeq <= m_watermark)
        {
            continue;
        }
        if (e.eventSeq != m_watermark + 1)
        {
            break; // never inside one reply; asked again from the watermark
        }
        acceptInOrder(e);
        m_stats.replayedEvents.fetch_add(1, std::memory_order_relaxed);
    }
    m_gap.targetSeq = r.end.lastSeq;
    drainBuffer();
    closeGapIfDone();
}

void EventFollower::overrun(std::int64_t newWatermark, GapReason reason)
{
    if (!m_window.empty())
    {
        m_evictedMaxPosition = std::max(m_evictedMaxPosition, m_window.back().logPosition);
    }
    for (const auto &[seq, e] : m_gap.buffer)
    {
        if (seq <= newWatermark)
        {
            m_evictedMaxPosition = std::max(m_evictedMaxPosition, e.logPosition);
        }
    }
    m_window.clear();
    m_watermark = std::max(m_watermark, newWatermark);
    m_backfill = Backfill{};
    m_listener.onOverrun(reason);
    drainBuffer();
    m_gap.targetSeq = m_watermark;
    closeGapIfDone();
}

// ================================================================ backfill

void EventFollower::startBackfill(std::int64_t afterSeq)
{
    if (m_backfill.running)
    {
        return;
    }
    const std::int64_t first = windowFirstSeq();
    m_backfill = Backfill{};
    m_backfill.running = true;
    m_backfill.from = afterSeq;
    m_backfill.cursor = afterSeq;
    m_backfill.frontSeq = first;
    m_backfill.to = first - 1;
}

void EventFollower::onBackfillReply(const session::EventsReply &r)
{
    Backfill &b = m_backfill;
    b.inFlight = false;
    m_coreLastSeq = r.end.lastSeq;
    m_coreFirstAvailable = r.end.firstAvailableSeq;
    if (!b.running)
    {
        return;
    }
    if ((0 == r.end.count && r.end.firstAvailableSeq > b.cursor + 1) || r.end.nextFromSeq > r.end.lastSeq ||
        0 == r.end.count)
    {
        b = Backfill{}; // the core's ring no longer covers it: the owner judges the waiting resumes again
        return;
    }
    for (const wire::OrderEvent &e : r.events)
    {
        if (e.eventSeq <= b.cursor)
        {
            continue;
        }
        if (e.eventSeq != b.cursor + 1 || e.eventSeq > b.to)
        {
            break;
        }
        b.events.push_back(e);
        b.cursor = e.eventSeq;
        m_stats.replayedEvents.fetch_add(1, std::memory_order_relaxed);
    }
    if (b.cursor < b.to)
    {
        return; // the next page (doWork)
    }
    const bool fits = static_cast<std::int64_t>(m_window.size() + b.events.size()) <= m_settings.eventWindow;
    if (windowFirstSeq() == b.frontSeq && fits)
    {
        for (auto it = b.events.rbegin(); it != b.events.rend(); ++it)
        {
            m_window.push_front(*it);
        }
        m_stats.backfills.fetch_add(1, std::memory_order_relaxed);
    }
    b = Backfill{};
}

// ================================================================ the duty cycle

void EventFollower::submit(Kind kind, session::Command command)
{
    const session::SubmitResult r = m_queries.submit(std::move(command));
    m_stats.eventQueries.fetch_add(1, std::memory_order_relaxed);
    if (r.accepted)
    {
        m_outstanding.emplace(r.ticket, kind);
        return;
    }
    retryLater(kind);
}

int EventFollower::doWork(std::int64_t nowNs)
{
    int work = 0;
    // the replay of an open gap, one page at a time
    if (m_gap.open && !m_gap.inFlight && m_watermark >= 0)
    {
        m_gap.inFlight = true;
        wire::RequestOrderEvents q;
        q.fromEventSeq = m_watermark;
        q.maxEvents = static_cast<std::int32_t>(std::min<std::int64_t>(m_settings.replayPage, 1 << 30));
        submit(Kind::REPLAY, session::Command{ q });
        work++;
    }
    // the backfill round, one page at a time
    if (m_backfill.running && !m_backfill.inFlight)
    {
        m_backfill.inFlight = true;
        wire::RequestOrderEvents q;
        q.fromEventSeq = m_backfill.cursor;
        q.maxEvents = static_cast<std::int32_t>(std::min<std::int64_t>(
            std::min<std::int64_t>(m_settings.replayPage, m_backfill.to - m_backfill.cursor), 1 << 30));
        submit(Kind::BACKFILL, session::Command{ q });
        work++;
    }
    // the head probe: a real round trip through the log, also the readiness signal
    if (m_registeredOnce && !m_probeInFlight &&
        (m_lastProbeSentNs < 0 || nowNs - m_lastProbeSentNs >= m_settings.headProbeMs * MS))
    {
        m_probeInFlight = true;
        m_lastProbeSentNs = nowNs;
        wire::RequestOrderEvents q;
        q.fromEventSeq = std::max<std::int64_t>(m_watermark, 0);
        q.maxEvents = 0;
        submit(Kind::PROBE, session::Command{ q });
        work++;
    }
    return work;
}

}}}
