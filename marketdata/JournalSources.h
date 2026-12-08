#ifndef GATEWAY_MARKETDATA_JOURNAL_SOURCES_H
#define GATEWAY_MARKETDATA_JOURNAL_SOURCES_H

#include <vector>

#include "cluster_tools/archive/aeron/ArchiveSource.h"

#include "MarketDataSettings.h"

namespace openexchange { namespace gateway { namespace marketdata {

// The archive source config of every archive of MD_ME_JOURNAL_ARCHIVES, in list order. Each carries the encoded
// ME_AUTH_CREDENTIAL (the GATEWAY key of the ME session) as the archive connect credentials: the ME settlement journal
// archive admits only a reader whose GATEWAY key its member names in SETTLEMENT_JOURNAL_READER_KEY_IDS, and a
// credentialed reader sends no StopReplay (the archive refuses it; closing the subscription ends the replay).
std::vector<cluster_tools::archive::aeron_archive::ArchiveSourceConfig> meJournalSourceConfigs(
    const MarketDataSettings &s);

}}}

#endif
