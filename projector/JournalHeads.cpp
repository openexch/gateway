#include "JournalHeads.h"

#include <algorithm>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <functional>
#include <memory>
#include <thread>

#include "cluster_tools/client/aeron/FatalErrors.h"
#include "cluster_tools/runtime/EmbeddedDriver.h"
#include "cluster_tools/runtime/JournalLine.h"

#include "gateway/common/Admin.h"
#include "gateway/common/ExitCodes.h"
#include "gateway/common/ProcessShell.h"

#include "FollowRules.h"
#include "JournalRecord.h"

namespace openexchange { namespace gateway { namespace projector {

namespace {

namespace ar = cluster_tools::archive;
namespace aa = cluster_tools::archive::aeron_archive;
namespace at = cluster_tools::client::aeron_transport;
namespace rt = cluster_tools::runtime;
using cluster_tools::runtime::Priority;
using cluster_tools::runtime::stderrLine;

using SteadyClock = std::chrono::steady_clock;

[[noreturn]] void fatal(const std::string &message)
{
    stderrLine(Priority::CRITICAL, "oe-projector: FATAL archive client: %s (exit 70)\n", message.c_str());
    std::fflush(stderr);
    std::_Exit(exit_code::SOFTWARE);
}

// The client closes here on every way out, also behind an exception: that close is not a fatal one.
struct DeliberateClose
{
    at::AeronFatalMonitor &monitor;
    ~DeliberateClose() { monitor.beginDeliberateClose(); }
};

struct Refused
{
    std::string why;
};

// One source, read step by step. Throws Refused with what the operator is told.
class SourceReader
{
public:
    SourceReader(const ProjectorSettings &s, std::size_t index, std::shared_ptr<aeron::Aeron> aeron,
        std::shared_ptr<at::AeronFatalMonitor> monitor) :
        // connect, then each request and each record: longer than the archive client's own timeout, whose text says more
        m_stepMs(s.archiveTimeoutMs * 2), m_streamId(s.archive.journalStreamId),
        m_source(named(archiveSourceConfig(s, index)), std::move(aeron), std::move(monitor), &m_metrics, {},
            [](const std::string &message) { fatal(message); })
    {
    }

    std::vector<JournalRun> read(std::int64_t &genesisId)
    {
        connect();
        ar::ListResult listed;
        until("its recordings were not listed", [&] {
            listed = m_source.list();
            return !listed.pending;
        });
        if (!listed.ok)
        {
            throw Refused{ "its recordings could not be listed: " + listed.error.message };
        }
        const ar::AuthoritativeChain chain =
            ar::authoritativeChain(ar::buildChain(std::move(listed.recordings), m_streamId).recordings, {});
        if (ar::ArchiveWait::NONE != chain.wait)
        {
            throw Refused{ std::string("its archive gives no record for now: ") + ar::archiveWaitName(chain.wait) +
                " (recording " + std::to_string(chain.key.recordingId) + ")" };
        }
        std::vector<JournalRun> runs;
        if (!chain.recordings.empty())
        {
            // the newest recording says which genesis this source is on: by its name, or, when it is the first one of a
            // log (named before the genesis was recorded, from record 1), by its records
            genesisId = chain.recordings.back().name.genesis;
        }
        for (const ar::Recording &recording : chain.recordings)
        {
            readRecording(recording, &recording == &chain.recordings.back(), runs, genesisId);
        }
        m_source.disconnect();
        return runs;
    }

private:
    static aa::ArchiveSourceConfig named(aa::ArchiveSourceConfig config)
    {
        config.recordingAlias = ar::CORE_ORDER_JOURNAL.recordingAlias;
        return config;
    }

    // Repeats `step` until it answers true; Refused once the time of one step passed.
    void until(const std::string &what, const std::function<bool()> &step)
    {
        const auto deadline = SteadyClock::now() + std::chrono::milliseconds(m_stepMs);
        while (!step())
        {
            if (SteadyClock::now() >= deadline)
            {
                throw Refused{ what + " within " + std::to_string(m_stepMs) + " ms" };
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
    }

    void connect()
    {
        until("its archive did not answer", [&] {
            const ar::ConnectPoll c = m_source.connectStep();
            if (ar::ConnectPoll::State::FAILED == c.state)
            {
                throw Refused{ loginRefusedBy(c.error.message) ? std::string(LOGIN_REFUSED_TEXT)
                                                               : "its archive could not be reached: " + c.error.message };
            }
            return ar::ConnectPoll::State::CONNECTED == c.state;
        });
    }

    void readRecording(const ar::Recording &r, bool newest, std::vector<JournalRun> &runs, std::int64_t &genesisId)
    {
        const std::string name = "recording " + std::to_string(r.key.recordingId);
        std::int64_t stop = r.stopPosition;
        if (r.active())
        {
            ar::ProbeResult p;
            until("the position of " + name + " was not answered", [&] {
                p = m_source.probe(r.key.recordingId);
                return ar::ProbeResult::State::PENDING != p.state;
            });
            if (ar::ProbeResult::State::ACTIVE != p.state)
            {
                throw Refused{ name + (ar::ProbeResult::State::STOPPED == p.state ? " stopped while it was read"
                                                                                 : ": " + p.error.message) };
            }
            stop = p.position;
        }
        if (stop == r.startPosition)
        {
            if (newest)
            {
                runs.push_back({ r.name.start, r.name.start - 1, 0 }); // the next record of this source goes here
            }
            return;
        }
        const std::optional<std::int64_t> lastAt = lastRecordPosition(r.startPosition, stop, r.key.termBufferLength);
        if (!lastAt)
        {
            throw Refused{ name + " (" + std::to_string(r.startPosition) + ".." + std::to_string(stop) +
                ") is not made of order journal records" };
        }
        const JournalRecord first = record(r, r.startPosition, name);
        const JournalRecord last = *lastAt == r.startPosition ? first : record(r, *lastAt, name);
        if (first.epoch != last.epoch || 0 == first.epoch || (0 != r.name.genesis && first.epoch != r.name.genesis))
        {
            throw Refused{ name + " holds records of genesis " + std::to_string(first.epoch) + " and " +
                std::to_string(last.epoch) + ", named for " + std::to_string(r.name.genesis) };
        }
        const std::int64_t term = r.key.termBufferLength;
        const auto index = [term](std::int64_t position) {
            return position / term * (term / RECORD_FRAME) + position % term / RECORD_FRAME;
        };
        if (first.seq < r.name.start || last.seq - first.seq != index(*lastAt) - index(r.startPosition))
        {
            throw Refused{ name + " is named from journalSeq " + std::to_string(r.name.start) + " and holds " +
                std::to_string(first.seq) + ".." + std::to_string(last.seq) + " in " +
                std::to_string(index(*lastAt) - index(r.startPosition) + 1) + " records: it has a hole" };
        }
        if (0 == genesisId)
        {
            genesisId = first.epoch;
        }
        // an older recording left by an earlier genesis speaks for another history; and one that begins where a newer one
        // does has nothing left to say
        if (first.epoch == genesisId && first.seq < r.endSeq)
        {
            runs.push_back({ first.seq, std::min(last.seq, r.endSeq - 1), first.event.updatedAtUs });
        }
    }

    // The one record at `position`: a replay of its frame and nothing after it, which ends by itself.
    JournalRecord record(const ar::Recording &r, std::int64_t position, const std::string &name)
    {
        const std::string at = "the record at " + std::to_string(position) + " of " + name;
        const ar::SubscriptionResult added = m_source.openSubscription(r.key.termBufferLength);
        if (ar::SubscriptionResult::State::ADDED != added.state)
        {
            throw Refused{ at + ": " + (ar::SubscriptionResult::State::STORAGE_REFUSED == added.state
                    ? "the media driver's directory has " + std::to_string(added.freeBytes) + " bytes free, the replay needs " +
                        std::to_string(added.requiredBytes)
                    : added.error.message) };
        }
        ar::ReplayRequest request;
        request.recordingId = r.key.recordingId;
        request.from = position;
        request.length = RECORD_FRAME;
        request.termBufferLength = r.key.termBufferLength;
        until(at + ": the replay endpoint was not resolved", [&] {
            const ar::EndpointPoll e = m_source.pollEndpoint();
            if (ar::EndpointPoll::State::FAILED == e.state)
            {
                throw Refused{ at + ": " + e.error.message };
            }
            request.endpoint = e.endpoint;
            return ar::EndpointPoll::State::RESOLVED == e.state;
        });
        until(at + ": the replay was not started", [&] {
            const ar::StartResult s = m_source.startReplay(request);
            if (!s.pending && !s.ok)
            {
                throw Refused{ at + ": the replay was refused: " + s.error.message };
            }
            return s.ok;
        });
        std::optional<JournalRecord> out;
        std::string why;
        until(at + " did not arrive", [&] {
            m_source.poll([&](std::uint8_t flags, const std::uint8_t *bytes, std::size_t length, std::int64_t) {
                JournalRecord got;
                if (ar::FRAME_FLAGS_UNFRAGMENTED != flags)
                {
                    why = "a fragment";
                }
                else if (decodeRecord(bytes, length, got, why))
                {
                    out = got;
                }
                return ar::SinkAction::BREAK;
            }, 1);
            return out || !why.empty();
        });
        m_source.closeSubscription();
        if (!out)
        {
            throw Refused{ at + " is refused: " + why };
        }
        return *out;
    }

    std::int64_t m_stepMs;
    std::int32_t m_streamId;
    ar::ArchiveMetrics m_metrics;
    aa::ArchiveSource m_source;
};

}

aa::ArchiveSourceConfig archiveSourceConfig(const ProjectorSettings &s, std::size_t index)
{
    aa::ArchiveSourceConfig config;
    config.identity.endpoint = s.archive.archives[index].text();
    config.identity.controlStreamId = s.archive.controlStreamId;
    config.identity.journalStreamId = s.archive.journalStreamId;
    config.identity.channel = s.archive.journalChannel;
    config.localHost = s.archive.localHost;
    config.replayStreamId = s.archive.replayStreamId;
    config.messageTimeoutNs = static_cast<std::uint64_t>(s.archiveTimeoutMs) * 1'000'000ULL;
    config.keyByArchiveId = false;
    config.credentials = s.clusterCredentials.encode();
    return config;
}

std::optional<Beginning> beginningOf(const std::vector<SourceRuns> &sources)
{
    std::vector<JournalRun> runs;
    for (const SourceRuns &s : sources)
    {
        runs.insert(runs.end(), s.runs.begin(), s.runs.end());
    }
    if (runs.empty())
    {
        return std::nullopt;
    }
    // from the newest record back, over every run that joins on
    std::int64_t newest = 0;
    for (const JournalRun &r : runs)
    {
        newest = std::max(newest, r.last);
    }
    std::int64_t first = newest + 1;
    for (bool moved = true; moved;)
    {
        moved = false;
        for (const JournalRun &r : runs)
        {
            if (r.first < first && r.last >= first - 1)
            {
                first = r.first;
                moved = true;
            }
        }
    }
    for (const JournalRun &r : runs)
    {
        if (r.first == first && r.last >= r.first)
        {
            return Beginning{ first, r.firstAtUs };
        }
    }
    return std::nullopt;
}

std::optional<std::int64_t> lastRecordPosition(std::int64_t start, std::int64_t stop, std::int32_t termLength)
{
    const std::int64_t term = termLength;
    if (term < RECORD_FRAME || start < 0 || stop <= start || 0 != start % term % RECORD_FRAME)
    {
        return std::nullopt;
    }
    const std::int64_t inTerm = stop % term;
    // a term ends with padding: a record never crosses into the next one, and no term is a multiple of the frame
    const std::int64_t end = 0 == inTerm ? stop - term + term / RECORD_FRAME * RECORD_FRAME : stop;
    if (0 != end % term % RECORD_FRAME || end - RECORD_FRAME < start)
    {
        return std::nullopt;
    }
    return end - RECORD_FRAME;
}

JournalHeads readJournalHeads(const ProjectorSettings &s)
{
    JournalHeads out;
    const CommonSettings &c = s.common;
    std::unique_ptr<rt::EmbeddedDriver> driver;
    std::string dir = c.aeronDir;
    if (DriverMode::EMBEDDED == c.driverMode)
    {
        ProcessIdentity id;
        id.processName = "oe-projector";
        id.dirPrefix = "oe-projector-command-";
        id.instanceKey = "HISTORY_PROJECTOR_INSTANCE_ID";
        const rt::EmbeddedDriverOptions options = embeddedDriverOptions(id, c);
        dir = rt::EmbeddedDriver::dirFor(c.driverDir, c.instanceId, options);
        driver = std::make_unique<rt::EmbeddedDriver>(options, [](const std::string &why) { fatal(why); });
        if (!driver->start(dir, false, out.error))
        {
            out.error = "embedded media driver: " + out.error;
            return out;
        }
    }
    try
    {
        auto monitor = std::make_shared<at::AeronFatalMonitor>([](const std::string &message) { fatal(message); });
        at::AeronClientOptions options;
        options.aeronDir = dir;
        options.clientName = "oe-projector command";
        options.driverTimeoutMs = c.driverTimeoutMs;
        const std::shared_ptr<aeron::Aeron> aeron = at::connectAeron(options, monitor);
        const DeliberateClose close{ *monitor }; // after `aeron`, so it speaks before the client closes
        for (std::size_t i = 0; i < s.archive.archives.size(); ++i)
        {
            SourceRuns source;
            source.endpoint = s.archive.archives[i].text();
            try
            {
                std::int64_t genesisId = 0;
                source.runs = SourceReader(s, i, aeron, monitor).read(genesisId);
                if (0 != genesisId && 0 != out.genesisId && genesisId != out.genesisId)
                {
                    throw Refused{ "it is on genesis " + std::to_string(genesisId) + ", the sources before it on " +
                        std::to_string(out.genesisId) };
                }
                out.genesisId = 0 != genesisId ? genesisId : out.genesisId;
            }
            catch (const Refused &r)
            {
                out.error = "source " + source.endpoint + ": " + r.why;
                return out;
            }
            out.sources.push_back(std::move(source));
        }
    }
    catch (const std::exception &e)
    {
        out.error = "Aeron client at " + dir + ": " + e.what();
    }
    return out;
}

std::string headsJson(const JournalHeads &heads)
{
    const auto pair = [](const std::optional<Beginning> &b) {
        return "\"firstSeq\":" + (b ? std::to_string(b->firstSeq) : std::string("null")) + ",\"firstTimeUs\":" +
            (b ? std::to_string(b->firstAtUs) : std::string("null"));
    };
    std::string out = "{\"genesisId\":" + (0 != heads.genesisId ? std::to_string(heads.genesisId) : std::string("null")) +
        "," + pair(beginningOf(heads.sources)) + ",\"heads\":[";
    for (std::size_t i = 0; i < heads.sources.size(); ++i)
    {
        out += (i ? ",{" : "{") + std::string("\"endpoint\":\"") + jsonEscape(heads.sources[i].endpoint) + "\"," +
            pair(beginningOf({ heads.sources[i] })) + "}";
    }
    return out + "]}";
}

}}}
