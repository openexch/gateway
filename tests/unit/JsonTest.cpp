// The one JSON parse of the gateway's inputs (Json.h): Boost.JSON's own parse, which keeps the last of two members with
// one key and reports nothing, and parseJson, which refuses such an object at any depth.
#include <string>

#include <boost/json.hpp>

#include "Check.h"
#include "gateway/common/Json.h"

using namespace openexchange::gateway;
namespace json = boost::json;

// The pinned Boost.JSON takes a repeated key silently, the last value winning: the reason parseJson exists. If a
// future Boost refuses it on its own, this case says so and the second pass can go.
TEST(json_boost_keeps_the_last_duplicate)
{
    boost::system::error_code ec;
    const json::value v = json::parse(R"({"username":"a","username":"b"})", ec);
    CHECK(!ec && v.is_object() && 1 == v.as_object().size() && "b" == v.as_object().at("username").as_string());
}

TEST(json_duplicate_keys_refused_at_any_depth)
{
    for (const char *ok : { R"({"username":"a","password":"b"})", R"({"a":{"a":1},"b":[{"a":1},{"a":2}]})",
             R"([{"x":1},{"x":2}])", R"({"a":{"b":1},"c":{"b":2}})", "1", "[]", "{}" })
    {
        const JsonParse p = parseJson(ok);
        CHECK_MSG(p.ok(), ok);
    }
    struct Case
    {
        const char *text;
        const char *key;
    };
    for (const Case &c : { Case{ R"({"username":"a","username":"b"})", "username" },
             Case{ R"({"username":"a","password":"x","username":"a"})", "username" },
             Case{ R"({"a":{"b":1,"b":2}})", "b" }, Case{ R"({"a":[{"x":1,"x":1}]})", "x" },
             Case{ R"([{"op":"ping","op":"ping"}])", "op" },
             Case{ R"({"user":1,"user":2})", "user" },
             // an escaped spelling is the same key: the scan compares keys after unescaping
             Case{ R"({"a\/b":1,"a/b":2})", "a/b" }, Case{ R"({"username":"a","\u0075sername":"b"})", "username" },
             Case{ R"({"\u0075ser":1,"user":2})", "user" } })
    {
        const JsonParse p = parseJson(c.text);
        CHECK_MSG(JsonParse::Outcome::DUPLICATE_KEY == p.outcome && c.key == p.detail, std::string(c.text) + " -> " +
                p.detail);
    }
    // a number no double holds (Boost.JSON reads it as infinity) is refused, never taken as inf
    for (const char *bad : { "{", R"({"a":1,})", "", "{} {}", R"({"a" 1})", R"({"a":1e400})", R"([-1e400])",
             R"({"a":{"b":[1E999]}})" })
    {
        CHECK_MSG(JsonParse::Outcome::INVALID == parseJson(bad).outcome, bad);
    }
}
