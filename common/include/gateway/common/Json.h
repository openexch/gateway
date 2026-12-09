#ifndef GATEWAY_COMMON_JSON_H
#define GATEWAY_COMMON_JSON_H

#include <string>
#include <string_view>

#include <boost/json/value.hpp>

// Json - the one JSON parse of every input this repository reads (REST bodies, the user stream and market-data
// WebSocket frames, JWT headers and claims). Boost.JSON's parse keeps the last of two members with the same key and
// says nothing; here an object that names a key twice, at any depth, is refused like a syntax error.

namespace openexchange { namespace gateway {

struct JsonParse
{
    enum class Outcome : unsigned char
    {
        OK,
        INVALID,      // not one JSON text (detail: the parser's message)
        DUPLICATE_KEY // valid JSON, but an object names a key twice (detail: the key)
    };
    Outcome outcome = Outcome::INVALID;
    boost::json::value value; // OK only
    std::string detail;

    bool ok() const noexcept { return Outcome::OK == outcome; }
};

JsonParse parseJson(std::string_view text);

}}

#endif
