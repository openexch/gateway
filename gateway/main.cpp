#include "cluster_tools/runtime/Supervisor.h"
#include "gateway/common/Settings.h"
#include "gateway/common/Version.h"

#include "GatewayApp.h"

int main(int argc, char **argv)
{
    if (const int code = openexchange::gateway::commandLine(argc, argv, "oe-gateway", &openexchange::gateway::gatewayDescribeJson); code >= 0)
    {
        return code;
    }
    cluster_tools::runtime::Supervisor::blockSignals(); // before any thread (the embedded driver and Aeron included)
    cluster_tools::runtime::Supervisor::ignoreSigpipe();
    return openexchange::gateway::gatewayMain({});
}
