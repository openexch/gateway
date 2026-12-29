// Test build only, never published: the production main of oe-projector whose commands take the journals from
// PROJ_TC_HEADS instead of asking the archives, so the commands can be tested without a core cluster:
//   PROJ_TC_HEADS="error TEXT"                          a source that did not answer
//   PROJ_TC_HEADS="GENESIS first last atUs [; first last atUs]..."   one source per part
#include <cstdlib>
#include <sstream>
#include <string>

#include "cluster_tools/runtime/Supervisor.h"

#include "ProjectorApp.h"

using namespace openexchange::gateway;

int main(int argc, char **argv)
{
    cluster_tools::runtime::Supervisor::blockSignals();
    cluster_tools::runtime::Supervisor::ignoreSigpipe();
    static ProjectorHooks hooks;
    hooks.readHeads = [](const ProjectorSettings &) {
        projector::JournalHeads heads;
        const char *text = std::getenv("PROJ_TC_HEADS");
        std::string all = nullptr == text ? "error PROJ_TC_HEADS is not set" : text;
        if (0 == all.rfind("error ", 0))
        {
            heads.error = all.substr(6);
            return heads;
        }
        std::istringstream in(all);
        in >> heads.genesisId;
        std::string part;
        while (std::getline(in, part, ';'))
        {
            projector::JournalRun run;
            std::istringstream(part) >> run.first >> run.last >> run.firstAtUs;
            heads.sources.push_back({ "source" + std::to_string(heads.sources.size()), { run } });
        }
        return heads;
    };
    return projectorMain(argc, argv, hooks);
}
