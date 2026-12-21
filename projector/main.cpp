#include "cluster_tools/runtime/Supervisor.h"
#include "gateway/common/Version.h"

#include "ProjectorApp.h"
#include "ProjectorSettings.h"

int main(int argc, char **argv)
{
    if (openexchange::gateway::versionRequested(argc, argv))
    {
        return openexchange::gateway::printVersion("oe-projector");
    }
    if (openexchange::gateway::describeRequested(argc, argv))
    {
        return openexchange::gateway::printDescription(openexchange::gateway::projectorDescribeJson());
    }
    cluster_tools::runtime::Supervisor::blockSignals(); // before any thread (the embedded driver and Aeron included)
    cluster_tools::runtime::Supervisor::ignoreSigpipe();
    static const openexchange::gateway::ProjectorHooks hooks;
    return openexchange::gateway::projectorMain(argc, argv, hooks);
}
