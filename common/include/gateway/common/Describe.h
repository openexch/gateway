#ifndef GATEWAY_COMMON_DESCRIBE_H
#define GATEWAY_COMMON_DESCRIBE_H

#include <string>
#include <vector>

// Describe - what one build of a process says about itself for its package manifest (`<binary> --describe`, one JSON
// line, written into manifest.json by the publish job):
//
//   {"settings":["<ENV_KEY>",...],"provides":{"<interface>":<int>,...},"requires":{"<interface>":[<min>,<max>],...}}
//
// settings  every environment key the process's settings pass reads: the table that pass builds on an empty
//           environment (every read runs; a missing required key is a problem, never an early return), sorted, so
//           the list cannot drift from the reader. The same pass refuses a key under its prefixes that is not here.
// provides  what the process produces or serves, at the version the code carries (the constant the path, the schema
//           record or the database row is spelt from), and the capabilities it serves at 1.
// requires  the inclusive range each decoder or reader of the process accepts, from the constant that gates it.
//           The package's interfaces.json carries the ranges the manifest publishes; package.py refuses a package
//           whose interfaces.json differs from what its processes describe.
//
// Interface names are lower case and hyphenated; package.py refuses a name it does not know.

namespace openexchange { namespace gateway {

struct ProvidedInterface
{
    std::string name;
    int version = 0;
};

struct RequiredInterface
{
    std::string name;
    int min = 0;
    int max = 0;
};

struct Description
{
    std::vector<std::string> settings;
    std::vector<ProvidedInterface> provides;
    std::vector<RequiredInterface> required; // "requires" in the JSON
};

// The one JSON line (keys in the order above, interfaces sorted by name).
std::string describeJson(Description d);

// One per binary of the package; each is the `--describe` answer of its process.
Description gatewayDescription();
Description streamDescription();
std::string gatewayDescribeJson();
std::string streamDescribeJson();

}}

#endif
