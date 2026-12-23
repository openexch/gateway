#include "gateway/common/FrontLog.h"

#include <unistd.h>

#include <atomic>
#include <cstdarg>
#include <cstdio>
#include <mutex>
#include <string>

#include "cluster_tools/runtime/JournalLine.h"


namespace openexchange { namespace gateway {

using cluster_tools::runtime::Priority;
using cluster_tools::runtime::journalLine;
using cluster_tools::runtime::journalStream;

namespace {

std::mutex g_mutex;
std::atomic<const char *> g_process{ "gateway" };

const char *levelName(FrontLevel level)
{
    switch (level)
    {
        case FrontLevel::INFO: return "INFO";
        case FrontLevel::WARN: return "WARN";
        case FrontLevel::ERROR: return "ERROR";
        case FrontLevel::CRITICAL: return "CRITICAL";
    }
    return "?";
}

Priority priorityOf(FrontLevel level)
{
    switch (level)
    {
        case FrontLevel::INFO: return Priority::INFO;
        case FrontLevel::WARN: return Priority::WARNING;
        case FrontLevel::ERROR: return Priority::ERROR;
        case FrontLevel::CRITICAL: return Priority::CRITICAL;
    }
    return Priority::INFO;
}

}

void setFrontLogProcess(const char *processName)
{
    g_process.store(processName, std::memory_order_release);
}

void frontLog(FrontLevel level, const char *format, ...)
{
    char text[8192]; // an escaped admin request body fits
    va_list args;
    va_start(args, format);
    std::vsnprintf(text, sizeof(text), format, args);
    va_end(args);
    std::lock_guard<std::mutex> lock(g_mutex);
    if (journalStream(STDERR_FILENO))
    {
        const std::string line = journalLine(priorityOf(level),
            FrontLevel::CRITICAL == level ? std::string("CRITICAL ") + text : std::string(text));
        std::fwrite(line.data(), 1, line.size(), stderr);
        std::fflush(stderr);
        return;
    }
    std::fprintf(stderr, "%s %s %s\n", g_process.load(std::memory_order_acquire), levelName(level), text);
    std::fflush(stderr);
}

}}
