#include "gateway/common/Describe.h"

#include <algorithm>

#include "gateway/common/Api.h"
#include "gateway/common/Environment.h"
#include "gateway/common/History.h"
#include "gateway/common/Settings.h"
#include "gateway/common/Wire.h"

namespace openexchange { namespace gateway {

namespace {

// Interface and setting names are [a-z0-9-] and [A-Z0-9_]: nothing to escape.
std::string jsonString(const std::string &s)
{
    return "\"" + s + "\"";
}

// The capabilities oe-gateway serves, each provided at 1 (the console requires them by name):
//   funded-demo-balances, manual-demo-balances  the demo balance modes of GATEWAY_ALLOW_TREASURY_LANE
//   market-catalog          the build accepts configured markets and their asset table
//   ready-edge              GET /ready/edge on the public listeners (GatewayFront, a load balancer's health check)
//   ready-edge-environment  its answer names <P>_ENVIRONMENT_ID, and the gateway's goes through the request counters
//                           and a per-source budget
//   simulator-any-market    funded demo mode funds the simulator's bots of up to 64 markets, not of seven
const std::vector<std::string> &gatewayCapabilities()
{
    static const std::vector<std::string> names{ "funded-demo-balances", "manual-demo-balances", "market-catalog",
        "ready-edge", "ready-edge-environment", "simulator-any-market" };
    return names;
}

const RequiredInterface &moneyWire()
{
    // the money frame decoder accepts exactly the schema version its codecs were generated from (Wire.cpp)
    static const RequiredInterface r{ "money-wire", wire::MONEY_SCHEMA_VERSION, wire::MONEY_SCHEMA_VERSION };
    return r;
}

}

std::string describeJson(Description d)
{
    std::sort(d.provides.begin(), d.provides.end(),
        [](const ProvidedInterface &a, const ProvidedInterface &b) { return a.name < b.name; });
    std::sort(d.required.begin(), d.required.end(),
        [](const RequiredInterface &a, const RequiredInterface &b) { return a.name < b.name; });
    std::string s = "{\"settings\":[";
    for (std::size_t i = 0; i < d.settings.size(); ++i)
    {
        s += (0 == i ? "" : ",") + jsonString(d.settings[i]);
    }
    s += "],\"provides\":{";
    for (std::size_t i = 0; i < d.provides.size(); ++i)
    {
        s += (0 == i ? "" : ",") + jsonString(d.provides[i].name) + ":" + std::to_string(d.provides[i].version);
    }
    s += "},\"requires\":{";
    for (std::size_t i = 0; i < d.required.size(); ++i)
    {
        const RequiredInterface &r = d.required[i];
        s += (0 == i ? "" : ",") + jsonString(r.name) + ":[" + std::to_string(r.min) + "," + std::to_string(r.max) + "]";
    }
    return s + "}}";
}

Description gatewayDescription()
{
    Description d;
    // an empty environment: every read runs and no directory is probed
    d.settings = parseGatewaySettings(MapEnvironment()).known;
    d.provides.push_back({ "gateway-api", api::GATEWAY_API_VERSION });
    for (const std::string &name : gatewayCapabilities())
    {
        d.provides.push_back({ name, 1 });
    }
    d.required.push_back(moneyWire());
    // GET /api/v2/balances/movements reads the core money database's read relation (History.cpp)
    d.required.push_back({ "money-read-db", history::MONEY_READ_CONTRACT_VERSION, history::MONEY_READ_CONTRACT_VERSION });
    return d;
}

Description streamDescription()
{
    Description d;
    d.settings = parseStreamSettings(MapEnvironment()).known;
    d.provides.push_back({ "gateway-api", api::GATEWAY_API_VERSION }); // the user stream, /ws/v<N>
    d.required.push_back(moneyWire());
    return d;
}

std::string gatewayDescribeJson()
{
    return describeJson(gatewayDescription());
}

std::string streamDescribeJson()
{
    return describeJson(streamDescription());
}

}}
