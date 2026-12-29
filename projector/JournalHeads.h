#ifndef GATEWAY_PROJECTOR_JOURNAL_HEADS_H
#define GATEWAY_PROJECTOR_JOURNAL_HEADS_H

#include <cstddef>
#include <cstdint>
#include <optional>
#include <string>
#include <vector>

#include "cluster_tools/archive/aeron/ArchiveSource.h"

#include "ProjectorSettings.h"

// JournalHeads - what the sources' order journals still hold, read by the commands (never by the service): a history whose
// first events are gone from every source can only begin later, and --rebuild may not empty a history the sources can no
// longer fill.
//
// Every configured source is asked, and every one has to answer: a source that does not may be the one that holds more.
// Of each recording that may speak (cluster_tools authoritativeChain: an older recording only below the start of a newer
// one) the first and the last record are read, with a replay of exactly one frame each, so a long journal costs no more
// than a short one. A recording is dense inside; a hole can only be between two recordings (retention cut the newer one,
// or a member came back from a snapshot above its last record), and that is what the first and last records show.
//
// A record is one frame of RECORD_FRAME bytes at a multiple of it inside its term, so the last record of a recording is
// found from its end position. Anything that does not fit is refused, never guessed.

namespace openexchange { namespace gateway { namespace projector {

inline constexpr std::int64_t RECORD_FRAME = 288; // 32 (data frame header) + 240 (the message), aligned to 32

// A run of records one recording holds: every sequence first..last. An active recording without a record yet is a run
// with last = first - 1.
struct JournalRun
{
    std::int64_t first = 0;
    std::int64_t last = 0;
    std::int64_t firstAtUs = 0; // the first record's own time (updatedAtUs); 0: no record
};

struct SourceRuns
{
    std::string endpoint;
    std::vector<JournalRun> runs; // oldest first
};

// Where a history can begin: the record from which on the runs together hold every one up to the newest.
struct Beginning
{
    std::int64_t firstSeq = 0;
    std::int64_t firstAtUs = 0;
};

// nullopt: the runs hold no record, or the newest recording holds none yet and starts above every record there is.
std::optional<Beginning> beginningOf(const std::vector<SourceRuns> &sources);

// The position of the last record of a recording that ends at `stop` (above `start`); nullopt when the positions are not
// those of a journal of RECORD_FRAME frames.
std::optional<std::int64_t> lastRecordPosition(std::int64_t start, std::int64_t stop, std::int32_t termLength);

struct JournalHeads
{
    std::string error;          // not empty: a source did not answer, or what it holds cannot be read (nothing below counts)
    std::int64_t genesisId = 0; // the epoch of every record read; 0: no record
    std::vector<SourceRuns> sources; // in the configured order
};

// Reads every configured source through a media driver of its own (embedded: <driver dir>/oe-projector-command-<instance
// id>, so a running service of the same instance id is not in the way) or the external one.
JournalHeads readJournalHeads(const ProjectorSettings &settings);

// One JSON object: {"genesisId":G,"firstSeq":N,"firstTimeUs":T,"heads":[{"endpoint":...,"firstSeq":...,"firstTimeUs":...}]}.
// The outer pair is the beginning over all sources, the inner one that of the source alone; null where there is none.
std::string headsJson(const JournalHeads &heads);

// The archive client's settings of source `index`.
cluster_tools::archive::aeron_archive::ArchiveSourceConfig archiveSourceConfig(const ProjectorSettings &settings,
    std::size_t index);

}}}

#endif
