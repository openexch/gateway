// The log lines of the processes under the systemd journal ("<p>" and the text: no level word but CRITICAL, no process
// name on a front log line) and anywhere else, where they are exactly as they always were.
#include "CapturedStderr.h"
#include "Check.h"
#include "cluster_tools/runtime/JournalLine.h"
#include "gateway/common/FrontLog.h"
#include "gateway/common/Version.h"

using namespace openexchange::gateway;
using cluster_tools::runtime::Priority;
using cluster_tools::runtime::stderrLine;
using gwtest::capturedStderr;

TEST(journal_front_log)
{
    const auto body = [] {
        setFrontLogProcess("oe-gateway");
        frontLog(FrontLevel::INFO, "users store: ready");
        frontLog(FrontLevel::WARN, "history: %s", "ERROR:  no such relation\nLINE 1: SELECT 1\n        ^\n");
        frontLog(FrontLevel::ERROR, "unexpected core reply");
        frontLog(FrontLevel::CRITICAL, "users store: schema mismatch");
    };
    const std::string journal = capturedStderr(true, body);
    CHECK_MSG(journal == "<6>users store: ready\n<4>history: ERROR:  no such relation; LINE 1: SELECT 1\n"
        "<3>unexpected core reply\n<2>CRITICAL users store: schema mismatch\n", journal);
    const std::string plain = capturedStderr(false, body);
    CHECK_MSG(plain == "oe-gateway INFO users store: ready\noe-gateway WARN history: ERROR:  no such relation\n"
        "LINE 1: SELECT 1\n        ^\n\noe-gateway ERROR unexpected core reply\n"
        "oe-gateway CRITICAL users store: schema mismatch\n", plain);
}

TEST(journal_refused_argument)
{
    const auto body = [] {
        char name[] = "oe-gateway";
        char argument[] = "--port";
        char *argv[] = { name, argument, nullptr };
        CHECK(64 == commandLine(2, argv, "oe-gateway"));
    };
    const std::string journal = capturedStderr(true, body);
    CHECK_MSG(journal == "<3>oe-gateway: argument '--port' is not taken; usage: oe-gateway [--version] (settings from the "
        "environment)\n", journal);
    const std::string plain = capturedStderr(false, body);
    CHECK_MSG(plain == "oe-gateway: argument '--port' is not taken\nusage: oe-gateway [--version] (settings from the "
        "environment)\n", plain);
}

TEST(journal_plain_line)
{
    const auto body = [] { stderrLine(Priority::INFO, "%s setting %s=%s (default)\n", "oe-gateway", "X", "1"); };
    CHECK(capturedStderr(true, body) == "<6>oe-gateway setting X=1 (default)\n");
    CHECK(capturedStderr(false, body) == "oe-gateway setting X=1 (default)\n");
}
