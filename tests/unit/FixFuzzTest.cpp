// The FIX decoder under seeded random inputs: the golden corpus mutated (bytes flipped, inserted, deleted; fields
// repeated, swapped, emptied, replaced; truncations), most of them with BodyLength and CheckSum repaired so the field
// rules are reached. The same seeds give the same inputs on every run and with every compiler.
//
// The seed and the size come from the environment (GW_FIX_FUZZ_SEED, GW_FIX_FUZZ_ITERATIONS; defaults 1 and 300000).
//
// Properties, on every input: no crash, no read outside the input (each input is decoded from a heap copy of its exact
// size, which a sanitizer build checks), every input either decodes or is refused with a named rule, the answer is
// the same twice and in both transport modes, the framer and the decoder agree on the frame, and a decoded message
// holds only defined, distinct tags with every required tag present. Non-vacuity: every outcome, and at least 8
// garble rules and 7 reject reasons, are reached.
//
// Cases:
//   fix_fuzz_replay

#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <map>
#include <memory>
#include <random>
#include <set>
#include <string>
#include <vector>

#include "Check.h"
#include "FixCorpus.h"
#include "FixDecoder.h"

using namespace openexchange::gateway::fix;

namespace {

using Outcome = DecodeResult::Outcome;

std::uint64_t envOr(const char *name, std::uint64_t fallback)
{
    const char *v = std::getenv(name);
    return nullptr == v || '\0' == *v ? fallback : std::strtoull(v, nullptr, 10);
}

std::vector<std::string> splitFields(const std::string &m)
{
    std::vector<std::string> out;
    std::size_t p = 0;
    while (p < m.size())
    {
        const std::size_t s = m.find('\x01', p);
        if (std::string::npos == s)
        {
            out.push_back(m.substr(p));
            break;
        }
        out.push_back(m.substr(p, s - p + 1));
        p = s + 1;
    }
    return out;
}

// BodyLength and CheckSum made right again, when the first two and the last fields still look like 8, 9 and 10
std::string repair(const std::string &m)
{
    std::vector<std::string> f = splitFields(m);
    if (f.size() < 4 || f[0].rfind("8=", 0) != 0 || f[1].rfind("9=", 0) != 0 || f.back().rfind("10=", 0) != 0)
    {
        return m;
    }
    std::string body;
    for (std::size_t i = 2; i + 1 < f.size(); ++i)
    {
        body += f[i];
    }
    std::string out = f[0] + "9=" + std::to_string(body.size()) + "\x01" + body;
    unsigned sum = 0;
    for (const char c : out)
    {
        sum += static_cast<unsigned char>(c);
    }
    char trailer[16];
    std::snprintf(trailer, sizeof trailer, "10=%03u\x01", sum % 256);
    return out + trailer;
}

const char *const TAGS[] = { "1", "6", "8", "9", "10", "11", "34", "35", "37", "38", "40", "41", "43", "44", "49",
    "52", "54", "55", "56", "58", "59", "60", "93", "97", "108", "112", "115", "122", "141", "152", "384", "453",
    "554", "585", "7777", "9001", "9005", "0", "035", "x" };
const char *const VALUES[] = { "", "0", "1", "Y", "N", "D", "-1", "1.5", "1.123456789", "92233720368.54775808",
    "20261128-12:00:00", "20261131-12:00:00", "\xc3\xa9", "a b", "\x7f", "=", "99999999999999999999", "7" };

std::string mutate(const std::string &seed, std::mt19937_64 &rng)
{
    std::string m = seed;
    const int steps = 1 + static_cast<int>(rng() % 3);
    for (int s = 0; s < steps && !m.empty(); ++s)
    {
        std::vector<std::string> f = splitFields(m);
        const std::size_t i = rng() % f.size();
        const std::size_t j = rng() % f.size();
        switch (rng() % 10)
        {
        case 0: m[rng() % m.size()] = static_cast<char>(rng() % 256); break;
        case 1: m.insert(m.begin() + static_cast<long>(rng() % (m.size() + 1)), static_cast<char>(rng() % 256)); break;
        case 2: m.erase(rng() % m.size(), 1); break;
        case 3: m.resize(rng() % m.size()); break;
        case 4: // repeat a field elsewhere
            f.insert(f.begin() + static_cast<long>(j), f[i]);
            m.clear();
            for (const std::string &x : f) m += x;
            break;
        case 5: // swap two fields
            std::swap(f[i], f[j]);
            m.clear();
            for (const std::string &x : f) m += x;
            break;
        case 6: // a field's value replaced
        case 7:
        {
            const std::size_t eq = f[i].find('=');
            if (std::string::npos != eq)
            {
                f[i] = f[i].substr(0, eq + 1) + VALUES[rng() % (sizeof VALUES / sizeof VALUES[0])] + "\x01";
            }
            m.clear();
            for (const std::string &x : f) m += x;
            break;
        }
        default: // a field inserted
            f.insert(f.begin() + static_cast<long>(j), std::string(TAGS[rng() % (sizeof TAGS / sizeof TAGS[0])]) +
                    "=" + VALUES[rng() % (sizeof VALUES / sizeof VALUES[0])] + "\x01");
            m.clear();
            for (const std::string &x : f) m += x;
            break;
        }
    }
    return 0 != rng() % 10 ? repair(m) : m;
}

std::string key(const DecodeResult &r)
{
    std::string s = std::to_string(static_cast<int>(r.outcome)) + "/" + std::to_string(static_cast<int>(r.garble)) +
        "/" + std::to_string(static_cast<int>(r.reason)) + "/" + std::to_string(r.refTagId) + "/" + r.text + "/" +
        std::string(r.msgType) + "/" + (r.msgSeqNum ? std::to_string(*r.msgSeqNum) : "-") + "/" +
        (r.possDup ? (*r.possDup ? "Y" : "N") : "-");
    for (const Field &f : r.message.fields())
    {
        s += "|" + std::to_string(f.tag) + "=" + std::string(f.value);
    }
    return s;
}

}

TEST(fix_fuzz_replay)
{
    const std::uint64_t seed = envOr("GW_FIX_FUZZ_SEED", 1);
    const std::uint64_t iterations = envOr("GW_FIX_FUZZ_ITERATIONS", 300000);
    std::vector<std::string> seeds;
    for (const fixcorpus::Case &c : fixcorpus::load())
    {
        if (!c.outbound())
        {
            seeds.push_back(c.wire);
        }
    }
    CHECK(!seeds.empty());
    const Decoder tls(fix44(), DecoderOptions{ 4096, Transport::TLS, Direction::IN });
    const Decoder plain(fix44(), DecoderOptions{ 4096, Transport::PLAINTEXT, Direction::IN });
    std::mt19937_64 rng(seed);
    std::map<Outcome, std::uint64_t> outcomes;
    std::set<Garble> garbles;
    std::set<RejectReason> reasons;
    std::uint64_t broken = 0;
    for (std::uint64_t n = 0; n < iterations && 0 == broken; ++n)
    {
        const std::string input = mutate(seeds[rng() % seeds.size()], rng);
        // decoded from a heap copy of exactly its size
        std::unique_ptr<char[]> exact(new char[input.size() + (input.empty() ? 1 : 0)]);
        std::memcpy(exact.get(), input.data(), input.size());
        const std::string_view view(exact.get(), input.size());
        const DecodeResult a = tls.decode(view);
        const DecodeResult again = tls.decode(view);
        const DecodeResult b = plain.decode(view);
        auto fail = [&](const char *what) {
            std::printf("  seed %llu iteration %llu: %s\n", static_cast<unsigned long long>(seed),
                static_cast<unsigned long long>(n), what);
            ++broken;
        };
        if (key(a) != key(again))
        {
            fail("two decodes of one input differ");
        }
        if (key(a) != key(b))
        {
            fail("rule differs between TLS and plaintext");
        }
        outcomes[a.outcome]++;
        const FrameResult f = tls.frame(view);
        switch (a.outcome)
        {
        case Outcome::GARBLED:
            garbles.insert(a.garble);
            if (tls.garbledText(a.garble).rfind("garbled message: ", 0) != 0)
            {
                fail("a garbled answer without its text");
            }
            if (FrameResult::Status::COMPLETE == f.status && f.length == view.size() &&
                Garble::CHECKSUM_NOT_LAST != a.garble)
            {
                fail("the framer took a frame the decoder calls garbled by another rule");
            }
            break;
        case Outcome::REJECT:
        case Outcome::UNSUPPORTED:
        case Outcome::MESSAGE:
            if (FrameResult::Status::COMPLETE != f.status || f.length != view.size())
            {
                fail("the decoder read a message the framer does not frame");
            }
            break;
        }
        if (Outcome::REJECT == a.outcome)
        {
            reasons.insert(a.reason);
            if (a.text.empty() || a.refTagId < 0)
            {
                fail("a reject without its text");
            }
        }
        if (Outcome::UNSUPPORTED == a.outcome)
        {
            const MsgTypeDef *t = fix44().msgType(a.msgType);
            if (nullptr == t || nullptr != fix44().message(a.msgType, Direction::IN))
            {
                fail("unsupported answered for a MsgType the table defines or does not know");
            }
        }
        if (Outcome::MESSAGE == a.outcome)
        {
            const MessageDef *def = a.message.def();
            std::set<int> tags;
            for (const Field &field : a.message.fields())
            {
                if (nullptr == field.def || !tags.insert(field.tag).second)
                {
                    fail("a message with an undefined or repeated tag");
                }
            }
            for (const FieldRule &r : fix44().header)
            {
                if (r.required && 0 == tags.count(r.tag))
                {
                    fail("a message without a required header tag");
                }
            }
            for (const FieldRule &r : def->body)
            {
                if (r.required && 0 == tags.count(r.tag))
                {
                    fail("a message without a required body tag");
                }
            }
        }
    }
    std::printf("  fix_fuzz_replay: seed %llu, %llu inputs: %llu message, %llu reject, %llu unsupported, %llu garbled; "
                "%zu garble rules, %zu reject reasons\n",
        static_cast<unsigned long long>(seed), static_cast<unsigned long long>(iterations),
        static_cast<unsigned long long>(outcomes[Outcome::MESSAGE]),
        static_cast<unsigned long long>(outcomes[Outcome::REJECT]),
        static_cast<unsigned long long>(outcomes[Outcome::UNSUPPORTED]),
        static_cast<unsigned long long>(outcomes[Outcome::GARBLED]), garbles.size(), reasons.size());
    CHECK(0 == broken);
    CHECK_MSG(outcomes[Outcome::MESSAGE] > 0 && outcomes[Outcome::REJECT] > 0 && outcomes[Outcome::UNSUPPORTED] > 0 &&
            outcomes[Outcome::GARBLED] > 0,
        "an outcome never reached: the inputs are vacuous");
    CHECK_MSG(garbles.size() >= 8, "fewer than 8 garble rules reached");
    CHECK_MSG(reasons.size() >= 7, "fewer than 7 reject reasons reached");
}
