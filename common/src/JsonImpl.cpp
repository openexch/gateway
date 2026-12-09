// Boost.JSON compiled once into gw_common (the header-only form of the pinned Boost): every other file includes
// <boost/json.hpp> without its sources.
#include <boost/json/src.hpp>

#include <cmath>
#include <cstdint>
#include <set>
#include <vector>

#include "gateway/common/Json.h"

namespace openexchange { namespace gateway {

namespace {

namespace json = boost::json;
using error_code = boost::system::error_code;

// A SAX pass that stops at the first key an object names twice (Boost.JSON's value parser keeps the last one), keys
// compared after unescaping, and at the first number no double holds (the value parser reads 1e400 as infinity).
struct DuplicateKeyScan
{
    static constexpr std::size_t max_array_size = static_cast<std::size_t>(-1);
    static constexpr std::size_t max_object_size = static_cast<std::size_t>(-1);
    static constexpr std::size_t max_string_size = static_cast<std::size_t>(-1);
    static constexpr std::size_t max_key_size = static_cast<std::size_t>(-1);

    struct Frame
    {
        bool object = false;
        std::set<std::string> keys;
    };
    std::vector<Frame> frames;
    std::string partialKey;
    bool duplicate = false;
    std::string duplicateKey;
    bool nonFinite = false;

    bool on_document_begin(error_code &) { return true; }
    bool on_document_end(error_code &) { return true; }
    bool on_array_begin(error_code &)
    {
        frames.push_back(Frame{});
        return true;
    }
    bool on_array_end(std::size_t, error_code &)
    {
        frames.pop_back();
        return true;
    }
    bool on_object_begin(error_code &)
    {
        frames.push_back(Frame{ true, {} });
        return true;
    }
    bool on_object_end(std::size_t, error_code &)
    {
        frames.pop_back();
        return true;
    }
    bool on_string_part(json::string_view, std::size_t, error_code &) { return true; }
    bool on_string(json::string_view, std::size_t, error_code &) { return true; }
    bool on_key_part(json::string_view s, std::size_t, error_code &)
    {
        partialKey.append(s.data(), s.size());
        return true;
    }
    bool on_key(json::string_view s, std::size_t, error_code &ec)
    {
        partialKey.append(s.data(), s.size());
        std::string key = std::move(partialKey);
        partialKey.clear();
        if (!frames.back().keys.insert(key).second)
        {
            duplicate = true;
            duplicateKey = std::move(key);
            ec = boost::system::errc::make_error_code(boost::system::errc::invalid_argument);
            return false;
        }
        return true;
    }
    bool on_number_part(json::string_view, error_code &) { return true; }
    bool on_int64(std::int64_t, json::string_view, error_code &) { return true; }
    bool on_uint64(std::uint64_t, json::string_view, error_code &) { return true; }
    bool on_double(double d, json::string_view, error_code &ec)
    {
        if (!std::isfinite(d))
        {
            nonFinite = true;
            ec = boost::system::errc::make_error_code(boost::system::errc::result_out_of_range);
            return false;
        }
        return true;
    }
    bool on_bool(bool, error_code &) { return true; }
    bool on_null(error_code &) { return true; }
    bool on_comment_part(json::string_view, error_code &) { return true; }
    bool on_comment(json::string_view, error_code &) { return true; }
};

}

JsonParse parseJson(std::string_view text)
{
    JsonParse out;
    error_code ec;
    json::value v = json::parse(json::string_view(text.data(), text.size()), ec);
    if (ec)
    {
        out.outcome = JsonParse::Outcome::INVALID;
        out.detail = ec.message();
        return out;
    }
    // the same text, valid JSON by now, read again for its keys only
    json::basic_parser<DuplicateKeyScan> scan(json::parse_options{});
    error_code scanEc;
    scan.write_some(false, text.data(), text.size(), scanEc);
    if (scan.handler().duplicate)
    {
        out.outcome = JsonParse::Outcome::DUPLICATE_KEY;
        out.detail = scan.handler().duplicateKey;
        return out;
    }
    if (scan.handler().nonFinite)
    {
        out.outcome = JsonParse::Outcome::INVALID;
        out.detail = "number out of range";
        return out;
    }
    if (scanEc)
    {
        // unreachable: the value parser took the same text with the same options
        out.outcome = JsonParse::Outcome::INVALID;
        out.detail = scanEc.message();
        return out;
    }
    out.outcome = JsonParse::Outcome::OK;
    out.value = std::move(v);
    return out;
}

}}
