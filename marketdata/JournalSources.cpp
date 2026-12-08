#include "JournalSources.h"

namespace openexchange { namespace gateway { namespace marketdata {

std::vector<cluster_tools::archive::aeron_archive::ArchiveSourceConfig> meJournalSourceConfigs(
    const MarketDataSettings &s)
{
    const std::vector<std::uint8_t> credentials = s.meCredentials.encode();
    std::vector<cluster_tools::archive::aeron_archive::ArchiveSourceConfig> out;
    out.reserve(s.journal.archives.size());
    for (const cluster_tools::archive::ArchiveEndpoint &archive : s.journal.archives)
    {
        cluster_tools::archive::aeron_archive::ArchiveSourceConfig config;
        config.identity.endpoint = archive.text();
        config.identity.controlStreamId = s.journal.controlStreamId;
        config.identity.journalStreamId = s.journal.journalStreamId;
        config.identity.channel = s.journal.journalChannel;
        config.localHost = s.journal.localHost;
        config.replayStreamId = s.journal.replayStreamId;
        config.messageTimeoutNs = static_cast<std::uint64_t>(s.archiveTimeoutMs) * 1'000'000ULL;
        config.keyByArchiveId = false;
        config.credentials = credentials;
        out.push_back(std::move(config));
    }
    return out;
}

}}}
