#include "gateway/common/SnapshotStitch.h"

#include <deque>
#include <utility>

#include "gateway/common/Rest.h"

namespace openexchange { namespace gateway { namespace follow {

void applyEvent(StitchRows &rows, const wire::OrderEvent &e)
{
    if (rest::terminal(e.status))
    {
        rows.erase(e.orderId);
    }
    else
    {
        rows[e.orderId] = StitchRow{ e };
    }
}

void SnapshotStitch::reset()
{
    m_pages.clear();
    m_firstAsOf = -1;
    m_lastAsOf = -1;
    m_nextOrderId = 0;
    m_pagesDone = false;
}

bool SnapshotStitch::addPage(const session::SnapshotReply &r, std::int64_t userId, std::uint64_t &foreignRows)
{
    for (const wire::OrderSnapshotEntry &e : r.entries)
    {
        if (e.userId != userId)
        {
            foreignRows++; // the core scopes the query to the user: a foreign row is a defect, never shown
            continue;
        }
        m_pages[e.orderId] = StitchRow{ e };
    }
#ifdef GW_NC_SINGLE_PAGE_ASOF
    m_firstAsOf = r.end.asOfLogPosition; // test-only control: the span starts at the last page, not the first
#else
    if (m_firstAsOf < 0)
    {
        m_firstAsOf = r.end.asOfLogPosition;
    }
#endif
    m_lastAsOf = r.end.asOfLogPosition;
    if (0 != r.end.nextOrderId)
    {
        m_nextOrderId = r.end.nextOrderId;
        return false;
    }
    m_pagesDone = true;
    return true;
}

SnapshotStitch::Fold SnapshotStitch::fold(const EventFollower &events, std::int64_t userId, Result &out)
{
    if (!m_pagesDone || events.gapOpen())
    {
        return Fold::WAIT; // the window must hold every event up to the last page's position
    }
    if (events.evictedMaxPosition() > m_firstAsOf)
    {
        return Fold::RESTART; // the window lost an event of the span: the pages are read again
    }
    out.rows = std::move(m_pages);
    out.folded.clear();
    out.following.clear();
    const std::deque<wire::OrderEvent> &window = events.window();
    out.asOfSeq = window.empty() ? events.watermark() : window.front().eventSeq - 1;
    const wire::OrderEvent *lastFolded = nullptr;
    for (const wire::OrderEvent &e : window)
    {
        if (e.logPosition <= m_lastAsOf)
        {
            out.asOfSeq = e.eventSeq;
            if (e.userId == userId && e.logPosition > m_firstAsOf)
            {
                applyEvent(out.rows, e);
                lastFolded = &e;
                out.folded.push_back(&e);
            }
        }
        else if (e.userId == userId)
        {
            out.following.push_back(&e);
        }
    }
#ifdef GW_NC_STITCH_INCLUSIVE
    // test-only control: the events that follow start at asOfSeq instead of above it
    if (nullptr != lastFolded && lastFolded->eventSeq == out.asOfSeq)
    {
        out.following.insert(out.following.begin(), lastFolded);
    }
#else
    (void)lastFolded;
#endif
    reset();
    return Fold::DONE;
}

}}}
