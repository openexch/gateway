#ifndef GATEWAY_COMMON_VERSION_H
#define GATEWAY_COMMON_VERSION_H

#include <cstdio>
#include <cstring>
#include <string>

#include "cluster_tools/runtime/JournalLine.h"
#include "gateway/build_info.h"

namespace openexchange { namespace gateway {

// `<binary> --version`: one line on stdout, "<process> <version> source <commit> cluster-tools <commit>", then exit 0,
// before any setting is read, any thread starts or anything binds. The source commit is the one the binary was built
// from (GW_BUILD_SOURCE_SHA, or git HEAD at configure), the value /health reports as "build". The publish job and the
// box-side self-check compare it with the commit the release cut names; that check runs the binary on its own
// architecture, so it needs an answer that no configuration can stop.
inline bool versionRequested(int argc, char **argv)
{
    return 2 == argc && 0 == std::strcmp("--version", argv[1]);
}

inline int printVersion(const char *processName)
{
    std::printf("%s %s source %s cluster-tools %s\n", processName, GW_VERSION, GW_SOURCE_SHA, GW_CLUSTER_TOOLS_SHA);
    return 0 == std::fflush(stdout) ? 0 : 74; // 74: the line could not be written (EX_IOERR)
}

// `<binary> --describe`: one JSON line of what the build accepts, provides and requires (gateway/common/Describe.h),
// for its package manifest, then exit 0, before any setting of the environment is read.
inline bool describeRequested(int argc, char **argv)
{
    return 2 == argc && 0 == std::strcmp("--describe", argv[1]);
}

inline int printDescription(const std::string &line)
{
    std::printf("%s\n", line.c_str());
    return 0 == std::fflush(stdout) ? 0 : 74;
}

// The command line of oe-gateway, oe-stream and oe-marketdata (settings come from the environment only): no argument,
// or exactly `--version`, or exactly `--describe` (each of them passes `describe`).
// Anything else (another argument, a second one after --version) is refused with exit 64 (EX_USAGE) before any
// setting is read, naming the first argument not taken. Returns -1 when the process is to start, else the exit code.
inline int commandLine(int argc, char **argv, const char *processName, std::string (*describe)() = nullptr)
{
    if (argc <= 1)
    {
        return -1;
    }
    if (versionRequested(argc, argv))
    {
        return printVersion(processName);
    }
    if (nullptr != describe && describeRequested(argc, argv))
    {
        return printDescription(describe());
    }
    const char *refused = 0 == std::strcmp("--version", argv[1]) ? argv[2] : argv[1];
    cluster_tools::runtime::stderrLine(cluster_tools::runtime::Priority::ERROR,
        "%s: argument '%s' is not taken\nusage: %s [--version] (settings from the environment)\n",
        processName, refused, processName);
    return 64;
}

}}

#endif
