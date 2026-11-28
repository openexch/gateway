// The ClOrdID <-> clientOrderId mapping and the NewOrderSingle requestId (fix/ClOrdId.h).
//
// Cases:
//   fix_clordid_golden            clordid.txt: every accept, refuse and render line, both directions
//   fix_clordid_round_trip        every accepted ClOrdID renders back to itself (golden, boundaries, seeded random);
//                                 every other spelling of a UUID (uppercase, mixed case) is refused, never folded
//   fix_clordid_boundaries        16/17 characters, 0x20/0x21/0x7E/0x7F, variant bits 00/01/10/11, nil, 35/36/37
//   fix_clordid_forms_disjoint    seeded: the two forms never share a value, no form encodes 0/0, and no value has
//                                 two accepted ClOrdIDs; random 128-bit values render to at most one accepted text
//   fix_request_id_golden         clordid.txt requestid lines (SHA-256 of the domain-separated preimage)
//   fix_request_id_domain         a FIX requestId never equals the REST Idempotency-Key of the same text; CompIDs and
//                                 ClOrdID each change it

#include <cstdint>
#include <cstdio>
#include <fstream>
#include <map>
#include <random>
#include <set>
#include <sstream>
#include <string>

#include "Check.h"
#include "ClOrdId.h"
#include "gateway/common/Rest.h"

using namespace openexchange::gateway;
using fix::ClientOrderId;

namespace {

std::string hex128(const ClientOrderId &id)
{
    char buffer[33];
    std::snprintf(buffer, sizeof(buffer), "%016llx%016llx", static_cast<unsigned long long>(id.high),
        static_cast<unsigned long long>(id.low));
    return buffer;
}

ClientOrderId fromHex(const std::string &h)
{
    ClientOrderId id;
    id.high = static_cast<std::int64_t>(std::stoull(h.substr(0, 16), nullptr, 16));
    id.low = static_cast<std::int64_t>(std::stoull(h.substr(16, 16), nullptr, 16));
    return id;
}

std::string unescape(const std::string &s)
{
    std::string out;
    for (std::size_t i = 0; i < s.size(); ++i)
    {
        if ('\\' == s[i] && i + 3 < s.size() && 'x' == s[i + 1])
        {
            out.push_back(static_cast<char>(std::stoi(s.substr(i + 2, 2), nullptr, 16)));
            i += 3;
            continue;
        }
        out.push_back(s[i]);
    }
    return out;
}

struct Golden
{
    std::vector<std::pair<std::string, std::pair<std::string, std::string>>> accepts; // text, (hex, form)
    std::vector<std::string> refuses;
    std::vector<std::pair<std::string, std::string>> renders; // hex, text ("-" = omitted)
    struct Rid
    {
        std::string sender, target, clOrdId, hex;
    };
    std::vector<Rid> requestIds;
};

Golden readGolden()
{
    Golden g;
    std::ifstream in(std::string(GW_FIX_GOLDEN_DIR) + "/clordid.txt");
    CHECK_MSG(static_cast<bool>(in), "clordid.txt not found");
    std::string line;
    while (std::getline(in, line))
    {
        if (line.empty() || '#' == line[0])
        {
            continue;
        }
        std::istringstream f(line);
        std::string kind;
        f >> kind;
        if ("accept" == kind)
        {
            std::string text, hex, form;
            f >> text >> hex >> form;
            g.accepts.push_back({ text, { hex, form } });
        }
        else if ("refuse" == kind)
        {
            std::string text;
            f >> text;
            g.refuses.push_back(unescape(text));
        }
        else if ("refuse-empty" == kind)
        {
            g.refuses.push_back(std::string());
        }
        else if ("render" == kind)
        {
            std::string hex, text;
            f >> hex >> text;
            g.renders.push_back({ hex, text });
        }
        else if ("requestid" == kind)
        {
            Golden::Rid r;
            f >> r.sender >> r.target >> r.clOrdId >> r.hex;
            g.requestIds.push_back(r);
        }
        else
        {
            CHECK_MSG(false, "unknown golden line: " + line);
        }
    }
    CHECK(g.accepts.size() >= 10 && g.refuses.size() >= 10 && g.renders.size() >= 5 && g.requestIds.size() >= 3);
    return g;
}

bool reversible(const std::string &text)
{
    const auto parsed = fix::parseClOrdId(text);
    return parsed && fix::renderClOrdId(parsed->id) == text;
}

std::string randomShort(std::mt19937_64 &rng)
{
    std::uniform_int_distribution<int> length(1, 16);
    std::uniform_int_distribution<int> ch(0x21, 0x7E);
    std::string s(static_cast<std::size_t>(length(rng)), ' ');
    for (char &c : s)
    {
        c = static_cast<char>(ch(rng));
    }
    return s;
}

std::string randomRfcUuid(std::mt19937_64 &rng)
{
    const std::uint64_t high = rng();
    const std::uint64_t low = (rng() & 0x3FFFFFFFFFFFFFFFull) | 0x8000000000000000ull;
    return rest::formatUuid(static_cast<std::int64_t>(high), static_cast<std::int64_t>(low));
}

std::string upper(std::string s)
{
    for (char &c : s)
    {
        if (c >= 'a' && c <= 'f')
        {
            c = static_cast<char>(c - 'a' + 'A');
        }
    }
    return s;
}

}

TEST(fix_clordid_golden)
{
    const Golden g = readGolden();
    for (const auto &[text, expect] : g.accepts)
    {
        const auto parsed = fix::parseClOrdId(text);
        CHECK_MSG(parsed.has_value(), "refused: " + text);
        if (!parsed)
        {
            continue;
        }
        CHECK_MSG(hex128(parsed->id) == expect.first, text + " -> " + hex128(parsed->id));
        CHECK_MSG((fix::ClOrdIdForm::UUID == parsed->form ? "uuid" : "short") == expect.second, text);
        CHECK_MSG(fix::renderClOrdId(parsed->id) == text, text);
    }
    for (const std::string &text : g.refuses)
    {
        CHECK_MSG(!fix::parseClOrdId(text).has_value(), "accepted: '" + text + "'");
    }
    for (const auto &[hex, text] : g.renders)
    {
        const std::string rendered = fix::renderClOrdId(fromHex(hex));
        CHECK_MSG(rendered == ("-" == text ? std::string() : text), hex + " -> '" + rendered + "'");
    }
}

TEST(fix_clordid_round_trip)
{
    const Golden g = readGolden();
    std::vector<std::string> accepted;
    for (const auto &a : g.accepts)
    {
        accepted.push_back(a.first);
    }
    std::mt19937_64 rng(20261128);
    for (int i = 0; i < 20000; ++i)
    {
        accepted.push_back(randomShort(rng));
        accepted.push_back(randomRfcUuid(rng));
    }
    int bad = 0;
    for (const std::string &text : accepted)
    {
        if (!reversible(text))
        {
            if (++bad <= 3)
            {
                CHECK_MSG(false, "ClOrdID not reversible: " + text);
            }
        }
    }
    // a UUID has one accepted spelling: any other case is refused (it would come back lowercase)
    std::vector<std::string> uuids;
    for (const auto &a : g.accepts)
    {
        if ("uuid" == a.second.second)
        {
            uuids.push_back(a.first);
        }
    }
    for (int i = 0; i < 2000; ++i)
    {
        uuids.push_back(randomRfcUuid(rng));
    }
    for (const std::string &u : uuids)
    {
        for (std::string other : { upper(u), u.substr(0, 9) + upper(u.substr(9)) })
        {
            if (other == u)
            {
                continue; // no letter in that part
            }
            const auto parsed = fix::parseClOrdId(other);
            if (parsed && fix::renderClOrdId(parsed->id) != other)
            {
                if (++bad <= 3)
                {
                    CHECK_MSG(false, "ClOrdID not reversible: " + other + " comes back as " + fix::renderClOrdId(parsed->id));
                }
            }
        }
    }
    CHECK_MSG(0 == bad, "ClOrdID not reversible: " + std::to_string(bad) + " case(s)");
}

TEST(fix_clordid_boundaries)
{
    CHECK(fix::parseClOrdId(std::string(16, 'x')).has_value());
    CHECK(!fix::parseClOrdId(std::string(17, 'x')).has_value());
    CHECK(!fix::parseClOrdId(std::string(35, 'x')).has_value());
    CHECK(!fix::parseClOrdId(std::string(36, 'x')).has_value());
    CHECK(!fix::parseClOrdId(std::string(37, 'x')).has_value());
    CHECK(!fix::parseClOrdId("").has_value());
    CHECK(fix::parseClOrdId(std::string(1, '\x21')).has_value());
    CHECK(fix::parseClOrdId(std::string(1, '\x7E')).has_value());
    CHECK(!fix::parseClOrdId(std::string(1, '\x20')).has_value());
    CHECK(!fix::parseClOrdId(std::string(1, '\x7F')).has_value());
    CHECK(!fix::parseClOrdId(std::string("ab\x00", 3)).has_value());
    CHECK(!fix::parseClOrdId("ab\x01").has_value());
    // variant bits of byte 8: only 10 is a UUID form
    const std::string base = "123e4567-e89b-42d3-?456-426614174000";
    const std::map<char, bool> variant = { { '0', false }, { '3', false }, { '4', false }, { '7', false }, { '8', true },
        { '9', true }, { 'a', true }, { 'b', true }, { 'c', false }, { 'f', false } };
    for (const auto &[nibble, ok] : variant)
    {
        std::string u = base;
        u[19] = nibble;
        const auto parsed = fix::parseClOrdId(u);
        CHECK_MSG(parsed.has_value() == ok, u);
        if (parsed)
        {
            CHECK(fix::ClOrdIdForm::UUID == parsed->form);
        }
    }
    CHECK(!fix::parseClOrdId("00000000-0000-0000-0000-000000000000").has_value());
    CHECK(!fix::parseClOrdId("123E4567-E89B-42D3-A456-426614174000").has_value());
    // 0/0 is no ClOrdID: tag 11 is omitted
    CHECK(fix::renderClOrdId(ClientOrderId{}).empty());
    CHECK(std::string(fix::CLORDID_FORMS_TEXT).find("16") != std::string::npos);
    CHECK(std::string(fix::CLORDID_FORMS_TEXT).find("UUID") != std::string::npos);
}

TEST(fix_clordid_forms_disjoint)
{
    std::mt19937_64 rng(77);
    std::map<std::pair<std::int64_t, std::int64_t>, std::string> seen;
    int collisions = 0;
    for (int i = 0; i < 40000; ++i)
    {
        for (const std::string &text : { randomShort(rng), randomRfcUuid(rng) })
        {
            const auto parsed = fix::parseClOrdId(text);
            CHECK(parsed.has_value());
            if (!parsed)
            {
                continue;
            }
            CHECK(!parsed->id.none());
            const unsigned byte8 = static_cast<unsigned>(static_cast<std::uint64_t>(parsed->id.low) >> 56);
            if (fix::ClOrdIdForm::UUID == parsed->form)
            {
                CHECK(0x80 == (byte8 & 0xC0));
            }
            else
            {
                CHECK(0 == (byte8 & 0x80));
            }
            const auto key = std::make_pair(parsed->id.high, parsed->id.low);
            const auto [it, fresh] = seen.emplace(key, text);
            if (!fresh && it->second != text)
            {
                ++collisions;
            }
        }
    }
    CHECK_MSG(0 == collisions, "two ClOrdIDs share one value");
    // any 128 bits: what renders is either refused or reads back to the same bits
    int checked = 0;
    for (int i = 0; i < 200000; ++i)
    {
        ClientOrderId v{ static_cast<std::int64_t>(rng()), static_cast<std::int64_t>(rng()) };
        if (i % 4 == 1)
        {
            v.low = static_cast<std::int64_t>(static_cast<std::uint64_t>(v.low) & 0x00FFFFFFFFFFFFFFull); // byte 8 zero
        }
        const std::string text = fix::renderClOrdId(v);
        const auto parsed = fix::parseClOrdId(text);
        if (parsed)
        {
            ++checked;
            CHECK_MSG(parsed->id == v, hex128(v) + " renders " + text + " which reads " + hex128(parsed->id));
        }
    }
    CHECK(checked > 30000); // the RFC variant quarter of the values
}

TEST(fix_request_id_golden)
{
    const Golden g = readGolden();
    for (const Golden::Rid &r : g.requestIds)
    {
        const auto id = fix::newOrderRequestId(r.sender, r.target, r.clOrdId);
        CHECK_MSG(id.has_value(), r.clOrdId);
        if (id)
        {
            CHECK_MSG(hex128(*id) == r.hex, r.sender + " " + r.target + " " + r.clOrdId + " -> " + hex128(*id));
        }
    }
}

TEST(fix_request_id_domain)
{
    std::mt19937_64 rng(4242);
    std::vector<std::string> ids = { "ORD-1", "a", "123e4567-e89b-42d3-a456-426614174000" };
    for (int i = 0; i < 5000; ++i)
    {
        ids.push_back(randomShort(rng));
        ids.push_back(randomRfcUuid(rng));
    }
    int equal = 0;
    std::set<std::pair<std::int64_t, std::int64_t>> distinct;
    for (const std::string &c : ids)
    {
        const auto fixId = fix::newOrderRequestId("CLIENT1", "OEXCH", c);
        CHECK(fixId.has_value());
        if (!fixId)
        {
            continue;
        }
        distinct.insert({ fixId->high, fixId->low });
        const rest::RequestKey restKey = rest::parseIdempotencyKey(c, 1);
        if (rest::KeyStatus::OK == restKey.status && restKey.high == fixId->high && restKey.low == fixId->low)
        {
            ++equal;
        }
    }
    CHECK_MSG(0 == equal, "FIX requestId equals a REST Idempotency-Key (" + std::to_string(equal) + " ClOrdIDs)");
    CHECK(distinct.size() == std::set<std::string>(ids.begin(), ids.end()).size());
    const auto a = fix::newOrderRequestId("CLIENT1", "OEXCH", "ORD-1");
    const auto b = fix::newOrderRequestId("CLIENT2", "OEXCH", "ORD-1");
    const auto c = fix::newOrderRequestId("CLIENT1", "OEXCH2", "ORD-1");
    const auto d = fix::newOrderRequestId("CLIENT1", "OEXCH", "ORD-2");
    // the separators keep the fields apart: ("AB","C") and ("A","BC") differ
    const auto e = fix::newOrderRequestId("AB", "C", "x");
    const auto f = fix::newOrderRequestId("A", "BC", "x");
    CHECK(a && b && c && d && e && f);
    if (a && b && c && d && e && f)
    {
        CHECK(!(*a == *b) && !(*a == *c) && !(*a == *d) && !(*e == *f));
    }
}
