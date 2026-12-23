#ifndef GATEWAY_STREAM_MAINTENANCE_H
#define GATEWAY_STREAM_MAINTENANCE_H

#include <optional>

#include "gateway/common/AdminServer.h"

#include "EnginePoller.h"

// The maintenance notice on oe-stream's admin bind: whoever updates a cluster says so here, and says which node it is
// working on, so that the engine frame can tell planned work from a failure. oe-stream never infers it.
//
//   PUT    /maintenance/core, /maintenance/matchingEngine    {"nodeId": <member id or null>, "ttlSeconds": 1..900}
//   DELETE /maintenance/core, /maintenance/matchingEngine
//
// 204 when taken. 404 another path or a cluster that is not configured, 403 a peer that is not loopback, 405 another
// method, 400 a query string, a Content-Type other than application/json, a bad body or an unknown node, 413 a body over
// 1 KiB. The body is exactly the two keys, each once. The notice lives in memory and ends by itself
// (EnginePoller::setNotice). Every call is one line of the process log, with its answer.

namespace openexchange { namespace gateway { namespace stream {

// nullopt: the path is not under /maintenance. Runs on the admin thread.
std::optional<cluster_tools::runtime::HttpResponse> maintenanceCommand(const AdminRequest &request, EnginePoller &poller);

}}}

#endif
