#include "Maintenance.h"

#include <cstdint>
#include <string>
#include <string_view>

#include <boost/beast/core/string.hpp>
#include <boost/json.hpp>

#include "gateway/common/Admin.h"
#include "gateway/common/FrontLog.h"
#include "gateway/common/Json.h"

namespace openexchange { namespace gateway { namespace stream {

namespace json = boost::json;
namespace rt = cluster_tools::runtime;

namespace {

constexpr std::string_view ROOT = "/maintenance";
constexpr std::int64_t MAX_TTL_SECONDS = 900;
constexpr std::size_t LOGGED_TARGET_BYTES = 256;

rt::HttpResponse answer(int status, const std::string &why = "")
{
    rt::HttpResponse r;
    r.status = status;
    r.body = why.empty() ? why : why + "\n";
    return r;
}

rt::HttpResponse put(const AdminRequest &request, engine::Flavor flavor, EnginePoller &poller)
{
    if (1 != request.contentTypes.size() ||
        !boost::beast::iequals(request.contentTypes.front(), "application/json"))
    {
        return answer(400, "Content-Type must be application/json");
    }
    const JsonParse parsed = parseJson(request.body);
    if (JsonParse::Outcome::DUPLICATE_KEY == parsed.outcome)
    {
        return answer(400, "a key is given twice");
    }
    if (!parsed.ok() || !parsed.value.is_object())
    {
        return answer(400, "the body must be one JSON object");
    }
    const json::object &body = parsed.value.get_object();
    const json::value *node = body.if_contains("nodeId");
    const json::value *ttl = body.if_contains("ttlSeconds");
    if (nullptr == node || nullptr == ttl || 2 != body.size())
    {
        return answer(400, "the body takes exactly nodeId and ttlSeconds");
    }
    if (!ttl->is_int64() || ttl->get_int64() < 1 || ttl->get_int64() > MAX_TTL_SECONDS)
    {
        return answer(400, "ttlSeconds must be an integer from 1 to " + std::to_string(MAX_TTL_SECONDS));
    }
    std::optional<std::int64_t> nodeId;
    if (!node->is_null())
    {
        if (!node->is_int64() || !poller.hasNode(flavor, node->get_int64()))
        {
            return answer(400, "nodeId must be a configured member id or null");
        }
        nodeId = node->get_int64();
    }
    poller.setNotice(flavor, nodeId, ttl->get_int64());
    return answer(204);
}

rt::HttpResponse handle(const AdminRequest &request, EnginePoller &poller)
{
    const std::string_view target = request.target;
    const std::size_t question = target.find('?');
    const std::string_view path = target.substr(0, question);
    const bool core = "/maintenance/core" == path;
    if (!core && "/maintenance/matchingEngine" != path)
    {
        return answer(404, "not found");
    }
    if (!request.peerLoopback)
    {
        return answer(403, "only from this host");
    }
    const engine::Flavor flavor = core ? engine::Flavor::CORE : engine::Flavor::MATCHING_ENGINE;
    if (!poller.configured(flavor))
    {
        return answer(404, "this cluster is not configured");
    }
    if ("PUT" != request.method && "DELETE" != request.method)
    {
        return answer(405, "method not allowed");
    }
    if (std::string_view::npos != question)
    {
        return answer(400, "the admin endpoints take no query string");
    }
    if (request.bodyTooLarge)
    {
        return answer(413, "the body is over " + std::to_string(AdminServer::MAX_BODY_BYTES) + " bytes");
    }
    if ("PUT" == request.method)
    {
        return put(request, flavor, poller);
    }
    if (!request.body.empty())
    {
        return answer(400, "DELETE takes no body");
    }
    poller.clearNotice(flavor);
    return answer(204);
}

}

std::optional<rt::HttpResponse> maintenanceCommand(const AdminRequest &request, EnginePoller &poller)
{
    const std::string_view target = request.target;
    if (ROOT != target.substr(0, ROOT.size()) ||
        (target.size() > ROOT.size() && '/' != target[ROOT.size()] && '?' != target[ROOT.size()]))
    {
        return std::nullopt;
    }
    rt::HttpResponse r = handle(request, poller);
    // the answer first: the request's text is the caller's, escaped and of any length up to the bounds
    const std::string why = r.body.empty() ? "" : " (" + r.body.substr(0, r.body.size() - 1) + ")";
    frontLog(204 == r.status ? FrontLevel::INFO : FrontLevel::WARN, "maintenance: %d%s to %s %s from %s, body: %s",
        r.status, why.c_str(), jsonEscape(request.method.substr(0, 16)).c_str(),
        jsonEscape(request.target.substr(0, LOGGED_TARGET_BYTES)).c_str(), request.peer.c_str(),
        request.bodyTooLarge ? "(not read)" : request.body.empty() ? "(none)" : jsonEscape(request.body).c_str());
    return r;
}

}}}
