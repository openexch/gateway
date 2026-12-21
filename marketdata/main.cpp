#include "cluster_tools/runtime/Supervisor.h"
#include "gateway/common/Version.h"

#include "MarketDataApp.h"
#include "MarketDataSettings.h"

int main(int argc, char **argv)
{
    if (const int code = openexchange::gateway::commandLine(argc, argv, "oe-marketdata", &openexchange::gateway::marketdata::marketDataDescribeJson); code >= 0)
    {
        return code;
    }
    cluster_tools::runtime::Supervisor::blockSignals(); // before any thread (the embedded driver and Aeron included)
    cluster_tools::runtime::Supervisor::ignoreSigpipe();
    return openexchange::gateway::marketdata::marketDataMain();
}
