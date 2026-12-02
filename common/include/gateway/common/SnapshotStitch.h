#ifndef GATEWAY_COMMON_SNAPSHOT_STITCH_H
#define GATEWAY_COMMON_SNAPSHOT_STITCH_H

#include <cstdint>
#include <map>
#include <variant>
#include <vector>

#include "gateway/common/EventFollower.h"
#include "gateway/common/SessionParts.h"
#include "gateway/common/Wire.h"

// SnapshotStitch - one user's open orders as of a known eventSeq, from RequestOrderSnapshot pages and the event window
// of an EventFollower. Owned by the thread that owns the follower. Pure: it submits nothing; its owner asks for each
// page (fromOrderId = nextOrderId()) and hands the reply in.
//
// The pages are read one after the other while the log moves on, each as of its own log position. Every window event
// of the user with logPosition above the FIRST page's asOfLogPosition and at or below the LAST page's is folded into the
// merged pages in eventSeq order (events are full state; a terminal status removes the order). The result is as of S,
// the highest eventSeq at or below the last page's position; the user's window events above it follow, in order, as
// live updates. The fold waits while the follower has a gap open (the window must hold every event up to the last
// page's position) and asks for the pages again when the window lost an event of the span.
//
// Test-only controls (never in a published build; tests/CMakeLists.txt names the failure text each must produce):
// GW_NC_STITCH_INCLUSIVE (the events that follow start at S instead of above it), GW_NC_SINGLE_PAGE_ASOF (the folded
// span starts at the last page's position instead of the first page's).

namespace openexchange { namespace gateway { namespace follow {

// One open order: as a snapshot entry, or as the latest event that changed it.
struct StitchRow
{
    std::variant<wire::OrderSnapshotEntry, wire::OrderEvent> v;
};
using StitchRows = std::map<std::int64_t, StitchRow>; // orderId -> row

// Folds one event into a set of open orders: a terminal status removes the order, any other replaces its row.
void applyEvent(StitchRows &rows, const wire::OrderEvent &event);

class SnapshotStitch
{
public:
    enum class Fold : std::uint8_t
    {
        WAIT,    // the follower has a gap open (or no watermark yet): fold again once it has caught up
        RESTART, // the window lost an event of the span: reset() and read the pages again
        DONE,    // `out` holds the result; the stitch is reset (the next page asked is a first page)
    };
    struct Result
    {
        StitchRows rows;                                 // the open orders as of asOfSeq
        std::int64_t asOfSeq = -1;                       // S
        std::vector<const wire::OrderEvent *> folded;    // the user's events folded into the pages, in eventSeq order
        std::vector<const wire::OrderEvent *> following; // the user's window events above S, in eventSeq order
    };

    // Forgets every page: the next page asked is the first (fromOrderId 0).
    void reset();
    // One page of `userId`'s snapshot in; true when it was the last (its nextOrderId is 0), false when another page is to
    // be asked. A row of another user (a misattributed reply: never trusted) is dropped and counted in `foreignRows`.
    bool addPage(const session::SnapshotReply &reply, std::int64_t userId, std::uint64_t &foreignRows);
    // fromOrderId of the next page to ask.
    std::int64_t nextOrderId() const noexcept { return m_nextOrderId; }
    // Every page is in (the last page's nextOrderId was 0) and the fold has not run to DONE yet.
    bool pagesDone() const noexcept { return m_pagesDone; }
    // Folds the follower's window into the pages (only once pagesDone()). The pointers in `out` point into the
    // follower's window and stay valid until the follower is next called.
    Fold fold(const EventFollower &events, std::int64_t userId, Result &out);

private:
    StitchRows m_pages;              // the merged pages
    std::int64_t m_firstAsOf = -1;   // the first page's asOfLogPosition
    std::int64_t m_lastAsOf = -1;    // the last page's asOfLogPosition
    std::int64_t m_nextOrderId = 0;
    bool m_pagesDone = false;
};

}}}

#endif
