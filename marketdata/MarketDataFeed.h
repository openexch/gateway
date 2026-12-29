#ifndef GATEWAY_MARKETDATA_MARKET_DATA_FEED_H
#define GATEWAY_MARKETDATA_MARKET_DATA_FEED_H

#include <algorithm>
#include <atomic>
#include <cstddef>
#include <cstdint>

#include "cluster_tools/adapters/sbe/ForwarderCodec.h"
#include "cluster_tools/client/Backoff.h"
#include "cluster_tools/client/MarketDataStream.h"

#include "BookCore.h"

// MarketDataFeed - the ME session and its market data stream joined for BookCore, on the duty thread. The library's
// reader decides which frames count (epoch, term, version); this gives it the epoch the session's heartbeats name,
// hands BookCore what is left, and gives a silent stream a new subscription. The session goes on then; only a session
// that an old leader opened is closed.
//
// A silent stream is lost while the ME is known to have a market (BookCore::bookSeen, or a trade of this genesis). A
// stream that never brought a book, though MD_EXPECTED_MARKETS names one, may be lost or the market not listed yet: it
// is subscribed again too, with a pause that grows to MUTE_MAX_NS. An exchange nobody expects a market of sends nothing,
// and another subscription would not change that.
//
// `Client` is a ClusterClient (the tests bring a small one of their own).

namespace openexchange { namespace gateway { namespace marketdata {

template<typename Client>
class MarketDataFeed
{
public:
    // The ME repeats every book each 10 s. A silent stream is not taken for a lost one sooner than this, also when
    // MD_BOOK_STALE_MS is set lower: the books read stale then, but a quiet market is no fault of the subscription.
    static constexpr std::int64_t LOST_MIN_MS = 15'000;
    static constexpr std::int64_t BOOK_CHECK_NS = 1'000'000'000LL;
    static constexpr std::int64_t MUTE_MAX_NS = 120'000'000'000LL;
    // The books are served on beside a frame that could not be read (BookCore says so in readiness), so its end empties
    // none of them.
#ifndef MD_NC_UNREADABLE_RESETS
    static constexpr auto AFTER_UNREADABLE = cluster_tools::client::AfterUnreadable::KEEP_LADDERS;
#else
    static constexpr auto AFTER_UNREADABLE = cluster_tools::client::AfterUnreadable::RESET_LADDERS; // control build only
#endif

    MarketDataFeed(Client &client, BookCore &core, MdStats &stats, std::int64_t bookStaleMs) :
        m_client(client), m_core(core), m_stats(stats), m_stream(client, settings(bookStaleMs), AFTER_UNREADABLE),
        m_mute(settings(bookStaleMs).staleNs, MUTE_MAX_NS)
    {
        m_mute.next(); // the first silence is the first pause
    }

    // One session egress message, `frameTerm` the term stamped on it.
    void onEgress(const std::uint8_t *payload, std::size_t length, std::int64_t frameTerm, std::int64_t nowNs)
    {
        m_stream.bindEpoch(m_core.onEgress(payload, length, frameTerm, m_client.leadershipTermId(), nowNs));
    }

    // After the session's poll: the leader and the epoch are known from there.
    int poll(int fragmentLimit, std::int64_t nowNs)
    {
#ifdef MD_NC_REMEMBERED_EPOCH
        m_stream.bindEpoch(m_core.meEpoch()); // control build only (never published): no heartbeat of this session needed
#endif
        Sink sink{ m_core, nowNs };
        const int work = m_stream.poll(sink, fragmentLimit);
        if (m_muted && m_core.bookSeen())
        {
            m_muted = false;
            m_mute.reset();
            m_mute.next();
        }
        m_stats.staleTerm.store(m_stream.counters().staleTermDropped, std::memory_order_relaxed);
        m_stats.otherEpoch.store(m_stream.counters().foreignEpoch, std::memory_order_relaxed);
        return work;
    }

    // True when the owner must close the session and connect again: a leader whose term has ended opened it. Nothing
    // the stream does or fails to do is a reason.
    bool takeBehind(std::int64_t nowNs)
    {
#ifdef MD_NC_SILENCE_ENDS_SESSION
        if (!m_stream.reconnectDue(nowNs) && !m_stream.renewDue(nowNs, true)) // control build only (never published)
#else
        if (!m_stream.reconnectDue(nowNs))
#endif
        {
            return false;
        }
        m_stream.noteReconnect();
        m_stats.streamReconnects.store(m_stream.counters().reconnects, std::memory_order_relaxed);
        return true;
    }

    // A stream that is silent while there is a market gets a new subscription; true when it did. The session goes on.
    // `traded()` is asked at most once a second.
    template<typename Traded>
    bool renewSilent(std::int64_t nowNs, Traded &&traded)
    {
        if (!m_stream.renewDue(nowNs, true) || nowNs - m_nextBookCheckNs < 0)
        {
            return false;
        }
        m_nextBookCheckNs = nowNs + BOOK_CHECK_NS;
#ifndef MD_NC_EMPTY_IS_LOST
        if (!m_core.bookSeen() && !traded())
        {
#ifndef MD_NC_MUTE_IS_EMPTY
            if (!m_core.marketExpected() || (m_muted && nowNs - m_muteNextNs < 0))
            {
                return false;
            }
            m_muted = true;
            m_muteNextNs = nowNs + m_mute.next();
#else
            return false; // control build only (never published)
#endif
        }
#else
        (void)traded; // control build only (never published)
#endif
        m_stream.renew();
        m_stats.streamRenewals.store(m_stream.counters().renewals, std::memory_order_relaxed);
        return true;
    }

private:
    struct Sink
    {
        BookCore &core;
        std::int64_t now;
        void onMarketDataTerm(std::int64_t) { core.onMarketDataTerm(now); }
        void onMarketDataFrame(const cluster_tools::client::MarketDataFrame &f)
        {
            core.onMarketData(f.payload, f.length, now);
        }
        void onMarketDataForeignEpoch(const cluster_tools::client::MarketDataFrame &) {} // the reader counts it
        void onMarketDataRefused(const cluster_tools::client::MarketDataRefused &r)
        {
            core.onMarketDataRefused(
                cluster_tools::client::MarketDataRefusal::VERSION == r.why ? static_cast<std::int32_t>(r.version) : -1);
        }
    };

    static cluster_tools::client::MarketDataStreamSettings settings(std::int64_t bookStaleMs)
    {
        cluster_tools::client::MarketDataStreamSettings s;
        s.schemaId = cluster_tools::sbe_adapter::forwarder_codec::MATCH_SCHEMA_ID;
        s.schemaVersion = cluster_tools::sbe_adapter::forwarder_codec::MATCH_VERSION;
        s.staleNs = std::max(bookStaleMs, LOST_MIN_MS) * 1'000'000LL;
        return s;
    }

    Client &m_client;
    BookCore &m_core;
    MdStats &m_stats;
    cluster_tools::client::MarketDataStream<Client> m_stream;
    std::int64_t m_nextBookCheckNs = 0;
    cluster_tools::client::ExponentialBackoff m_mute; // between subscriptions of a stream that never brought a book
    std::int64_t m_muteNextNs = 0;
    bool m_muted = false;
};

}}}

#endif
