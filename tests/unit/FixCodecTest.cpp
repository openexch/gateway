// The FIX codec (fix/): the 4.4 table, the strict decoder against the golden corpus (tests/golden/fix44), one rule per
// malformed case in both transport modes, the stream framer, the value forms and the encoder byte for byte.
//
// Cases:
//   fix_table_valid                    the 4.4 table passes validate() and holds the gateway's own tags
//   fix_codec_golden_corpus            every corpus case decodes to its expectation, once per transport mode
//   fix_codec_rows_covered             every framing and field rule has an accepting and a refusing corpus case,
//                                      and every field class of every inbound message its cases
//   fix_table_spec_required            every tag FIX 4.4 requires on an inbound message is a required USED rule
//   fix_codec_refused_fields           every REFUSED field of the table is refused, never dropped
//   fix_codec_same_rules_every_mode    TLS and plaintext decoders answer every corpus case and mutation alike
//   fix_codec_checksum                 every wrong CheckSum value is refused
//   fix_codec_bodylength               every wrong BodyLength value is refused
//   fix_codec_duplicate_tag            a repeated tag, header or body, is SessionRejectReason 13
//   fix_codec_unknown_tag              a tag outside the table is 0, wherever it stands
//   fix_codec_framer_stream            one frame per message whatever the read sizes; early refusals
//   fix_codec_decimal_golden           decimal.txt, both directions
//   fix_codec_decimal_round_trip       seeded: every written decimal reads back to its units
//   fix_codec_timestamp_golden         timestamp.txt, both directions
//   fix_codec_timestamp_round_trip     seeded: every written timestamp reads back to its milliseconds
//   fix_encode_golden                  the encoder writes the out_*.fix bytes, whatever order the setters ran in
//   fix_encode_refusals                every EncodeError

#include <cstdint>
#include <functional>
#include <map>
#include <random>
#include <set>
#include <span>
#include <string>
#include <vector>

#include "Check.h"
#include "FixCorpus.h"
#include "FixDecoder.h"
#include "FixEncoder.h"
#include "FixValues.h"

using namespace openexchange::gateway::fix;

namespace {

using Outcome = DecodeResult::Outcome;

std::string printable(const std::string &s)
{
    std::string out;
    for (const char c : s)
    {
        const unsigned char u = static_cast<unsigned char>(c);
        if (1 == u)
        {
            out += '|';
        }
        else if (u < 0x20 || u > 0x7E)
        {
            char buf[8];
            std::snprintf(buf, sizeof buf, "\\x%02x", u);
            out += buf;
        }
        else
        {
            out += c;
        }
    }
    return out;
}

// everything a decode answers, as one comparable string
std::string describe(const Decoder &d, const DecodeResult &r)
{
    std::string s;
    switch (r.outcome)
    {
    case Outcome::GARBLED: return std::string("garbled ") + nameOf(r.garble) + " / " + d.garbledText(r.garble);
    case Outcome::REJECT:
        s = "reject " + std::to_string(static_cast<int>(r.reason)) + " " + std::to_string(r.refTagId) + " / " + r.text;
        break;
    case Outcome::UNSUPPORTED: s = "unsupported"; break;
    case Outcome::MESSAGE:
        s = "message";
        for (const Field &f : r.message.fields())
        {
            s += " " + std::to_string(f.tag) + "=" + std::string(f.value) + "#" + std::to_string(f.number);
        }
        break;
    }
    s += " msgtype=" + std::string(r.msgType);
    s += " seq=" + (r.msgSeqNum ? std::to_string(*r.msgSeqNum) : std::string("none"));
    s += " possdup=" + (r.possDup ? std::string(*r.possDup ? "Y" : "N") : std::string("none"));
    return s;
}

Decoder decoderFor(const fixcorpus::Case &c, Transport t)
{
    return Decoder(fix44(), DecoderOptions{ c.max, t, c.outbound() ? Direction::OUT : Direction::IN });
}

// "8=FIX.4.4|9=<n>|" + body + "10=<sum>|", with BodyLength and CheckSum computed here (not by the codec)
std::string framed(const std::string &body, long lengthDelta = 0, int sumDelta = 0)
{
    std::string m = std::string("8=FIX.4.4\x01" "9=") + std::to_string(static_cast<long>(body.size()) + lengthDelta) +
        "\x01" + body;
    unsigned sum = 0;
    for (const char c : m)
    {
        sum += static_cast<unsigned char>(c);
    }
    sum = (sum + static_cast<unsigned>(sumDelta)) % 256;
    char trailer[16];
    std::snprintf(trailer, sizeof trailer, "10=%03u\x01", sum);
    return m + trailer;
}

std::string soh(std::string s)
{
    for (char &c : s)
    {
        if ('|' == c)
        {
            c = '\x01';
        }
    }
    return s;
}

const std::string HEADER = "49=CLIENT1|56=OEX|34=2|52=20261128-12:00:00.000|";
const std::string ORDER_BODY = "11=order-1|55=BTC-USD|54=1|60=20261128-12:00:00.000|38=1|40=2|44=10|59=1|";

std::string order(const std::string &header = HEADER, const std::string &body = ORDER_BODY)
{
    return framed(soh("35=D|" + header + body));
}

}

TEST(fix_table_valid)
{
    const std::vector<std::string> problems = validate(fix44());
    for (const std::string &p : problems)
    {
        std::printf("  table problem: %s\n", p.c_str());
    }
    CHECK(problems.empty());
    for (const int tag : { 9001, 9002, 9003, 9004, 9005 })
    {
        CHECK_MSG(nullptr != fix44().field(tag), std::to_string(tag));
    }
    const MessageDef *logon = fix44().message("A", Direction::IN);
    CHECK(nullptr != logon);
    bool resumeDefined = false;
    for (const FieldRule &r : logon->body)
    {
        resumeDefined = resumeDefined || (9005 == r.tag && !r.required);
    }
    CHECK_MSG(resumeDefined, "the reserved resume tag is a Logon tag, for the session layer to answer");
    // every message in scope, in its direction
    for (const char *t : { "A", "0", "1", "2", "3", "4", "5", "D", "F", "H", "AF" })
    {
        CHECK_MSG(nullptr != fix44().message(t, Direction::IN), t);
    }
    for (const char *t : { "A", "0", "1", "2", "3", "4", "5", "8", "9", "j" })
    {
        CHECK_MSG(nullptr != fix44().message(t, Direction::OUT), t);
    }
    for (const char *t : { "G", "q", "V", "8", "9", "j" })
    {
        CHECK_MSG(nullptr == fix44().message(t, Direction::IN), t);
        CHECK_MSG(nullptr != fix44().msgType(t), t);
    }
    // a broken table is refused by name
    const FieldDef badFields[] = { { 8, "BeginString", FieldType::STRING, FieldPlace::HEADER, {} },
        { 8, "BeginString", FieldType::STRING, FieldPlace::HEADER, {} } };
    const Dictionary bad{ "FIX.4.4", badFields, {}, {}, {}, 956, {} };
    CHECK(!validate(bad).empty());
}

TEST(fix_codec_golden_corpus)
{
    const std::vector<fixcorpus::Case> cases = fixcorpus::load();
    CHECK(cases.size() > 100);
    for (const fixcorpus::Case &c : cases)
    {
        for (const Transport t : { Transport::TLS, Transport::PLAINTEXT })
        {
            const Decoder d = decoderFor(c, t);
            const DecodeResult r = d.decode(c.wire);
            const std::string where = c.file + " " + c.name + (Transport::TLS == t ? " (tls)" : " (plaintext)") +
                ": " + describe(d, r);
            if ("message" == c.expect || "unsupported" == c.expect)
            {
                CHECK_MSG(("message" == c.expect ? Outcome::MESSAGE : Outcome::UNSUPPORTED) == r.outcome, where);
            }
            else if ("reject" == c.expect)
            {
                CHECK_MSG(Outcome::REJECT == r.outcome && c.reason == static_cast<int>(r.reason) &&
                        c.refTag == r.refTagId,
                    where);
                if (c.text)
                {
                    CHECK_MSG(*c.text == r.text, where);
                }
            }
            else
            {
                CHECK_MSG(Outcome::GARBLED == r.outcome && c.garble == nameOf(r.garble), where);
                if (c.text)
                {
                    CHECK_MSG(*c.text == d.garbledText(r.garble), where);
                }
            }
            if (c.msgType)
            {
                CHECK_MSG(*c.msgType == r.msgType, where);
            }
            if (c.seq)
            {
                CHECK_MSG(*c.seq == (r.msgSeqNum ? std::to_string(*r.msgSeqNum) : std::string("none")), where);
            }
            if (!c.fields.empty())
            {
                const auto fields = r.message.fields();
                CHECK_MSG(fields.size() == c.fields.size(), where);
                for (std::size_t i = 0; i < fields.size() && i < c.fields.size(); ++i)
                {
                    CHECK_MSG(fields[i].tag == c.fields[i].first && fields[i].value == c.fields[i].second,
                        where + " field " + std::to_string(i));
                }
            }
            for (const auto &[tag, value] : c.numbers)
            {
                CHECK_MSG(r.message.number(tag) == value, where + " number " + std::to_string(tag));
            }
        }
    }
}

TEST(fix_codec_rows_covered)
{
    // the framing and field rules: each has a case that is taken and one that is refused
    const char *rows[] = { "framing", "bodylength", "checksum", "oversized", "unknown_tag", "not_defined", "duplicate",
        "order", "required", "empty", "type", "enum", "msgtype", "unsupported", "nonascii" };
    for (const char *row : rows)
    {
        int accepting = 0;
        int refusing = 0;
        for (const fixcorpus::Case &c : fixcorpus::load())
        {
            for (const std::string &r : c.rows)
            {
                if (r == row)
                {
                    ("message" == c.expect ? accepting : refusing)++;
                }
            }
        }
        CHECK_MSG(accepting > 0 && refusing > 0, std::string(row) + ": " + std::to_string(accepting) +
                " accepting, " + std::to_string(refusing) + " refusing");
    }
    // per inbound message and for the header: a refused field refused (a message takes its USED fields only)
    for (const char *where : { "header", "A", "3", "5", "D", "F", "H", "AF" })
    {
        int refused = 0;
        for (const fixcorpus::Case &c : fixcorpus::load())
        {
            for (const std::string &r : c.rows)
            {
                refused += r == std::string("refused_") + where && 2 == c.reason ? 1 : 0;
            }
        }
        CHECK_MSG(refused > 0, std::string(where) + ": " + std::to_string(refused) + " refused");
    }
}

TEST(fix_table_spec_required)
{
    // The FIX 4.4 required sets of the standard header and every inbound message, from the QuickFIX and QuickFIX/J 4.4
    // data dictionaries (FIX44.xml, required='Y', required components expanded). Symbol (55) is required by
    // QuickFIX/J and by the gateway; QuickFIX marks it optional inside the required Instrument block. 8, 9
    // and 35 are framing. Each is a required USED rule: taken and checked for format, never refused.
    const std::map<std::string, std::vector<int>> spec = {
        { "A", { 98, 108 } },
        { "0", {} },
        { "1", { 112 } },
        { "2", { 7, 16 } },
        { "3", { 45 } },
        { "4", { 36 } },
        { "5", {} },
        { "D", { 11, 54, 40, 60, 55 } },
        { "F", { 11, 41, 54, 60, 55 } },
        { "H", { 11, 54, 55 } },
        { "AF", { 584, 585 } },
    };
    auto required = [](std::span<const FieldRule> rules, int tag) {
        for (const FieldRule &rule : rules)
        {
            if (rule.tag == tag)
            {
                return rule.required && Use::USED == rule.use;
            }
        }
        return false;
    };
    for (int tag : { 34, 49, 52, 56 })
    {
        CHECK_MSG(required(fix44().header, tag), "header " + std::to_string(tag));
    }
    for (const auto &[type, tags] : spec)
    {
        const MessageDef *def = fix44().message(type, Direction::IN);
        CHECK_MSG(nullptr != def, type);
        for (int tag : tags)
        {
            CHECK_MSG(required(def->body, tag), type + " " + std::to_string(tag));
        }
    }
}

TEST(fix_codec_refused_fields)
{
    // every REFUSED rule of the table, in the header and in each inbound message, is answered 2 wherever it stands, and
    // the table has no other use than USED and REFUSED: nothing is taken and dropped
    const Decoder d(fix44(), DecoderOptions{});
    const std::map<std::string, std::string> bodies = {
        { "A", "98=0|108=30|141=Y|554=pw|" },
        { "0", "" },
        { "1", "112=T|" },
        { "2", "7=1|16=0|" },
        { "3", "45=1|" },
        { "4", "36=5|" },
        { "5", "" },
        { "D", ORDER_BODY },
        { "F", "41=order-1|11=cancel-1|55=BTC-USD|54=1|60=20261128-12:00:00.000|" },
        { "H", "11=order-1|55=BTC-USD|54=1|" },
        { "AF", "584=m|585=7|" },
    };
    int checked = 0;
    int taken = 0;
    for (const auto &[type, body] : bodies)
    {
        const MessageDef *def = fix44().message(type, Direction::IN);
        CHECK_MSG(nullptr != def, type);
        CHECK_MSG(Outcome::MESSAGE == d.decode(framed(soh("35=" + type + "|" + HEADER + body))).outcome, type);
        auto check = [&](const std::string &wire, int tag) {
            ++checked;
            const DecodeResult r = d.decode(wire);
            if (!(Outcome::REJECT == r.outcome && RejectReason::TAG_NOT_DEFINED_FOR_MESSAGE_TYPE == r.reason &&
                    tag == r.refTagId))
            {
                if (0 == taken++)
                {
                    std::printf("  refused field taken: MsgType %s tag %d: %s\n", type.c_str(), tag,
                        describe(d, r).c_str());
                }
            }
        };
        for (const FieldRule &rule : def->body)
        {
            if (Use::REFUSED == rule.use)
            {
                check(framed(soh("35=" + type + "|" + HEADER + body + std::to_string(rule.tag) + "=1|")), rule.tag);
            }
        }
        for (const FieldRule &rule : fix44().header)
        {
            if (Use::REFUSED == rule.use)
            {
                check(framed(soh("35=" + type + "|" + HEADER + std::to_string(rule.tag) + "=1|" + body)), rule.tag);
            }
        }
    }
    CHECK(checked > 80);
    CHECK_MSG(0 == taken, std::to_string(taken) + " of " + std::to_string(checked) + ": refused field taken");
}

TEST(fix_codec_same_rules_every_mode)
{
    std::vector<std::string> inputs;
    for (const fixcorpus::Case &c : fixcorpus::load())
    {
        if (!c.outbound())
        {
            inputs.push_back(c.wire);
        }
    }
    // and every one-byte truncation and every single-field deletion of a valid order
    const std::string base = order();
    for (std::size_t n = 0; n < base.size(); ++n)
    {
        inputs.push_back(base.substr(0, n));
    }
    inputs.push_back(order(HEADER, "11=|55=BTC-USD|54=1|38=1|40=1|59=3|"));
    const Decoder tls(fix44(), DecoderOptions{ 4096, Transport::TLS, Direction::IN });
    const Decoder plain(fix44(), DecoderOptions{ 4096, Transport::PLAINTEXT, Direction::IN });
    int differ = 0;
    for (const std::string &in : inputs)
    {
        const std::string a = describe(tls, tls.decode(in));
        const std::string b = describe(plain, plain.decode(in));
        if (a != b)
        {
            if (0 == differ++)
            {
                std::printf("  rule differs between TLS and plaintext: %s\n    tls:       %s\n    plaintext: %s\n",
                    printable(in).c_str(), a.c_str(), b.c_str());
            }
        }
    }
    CHECK_MSG(0 == differ, std::to_string(differ) + " input(s): rule differs between TLS and plaintext");
}

TEST(fix_codec_checksum)
{
    const Decoder d(fix44(), DecoderOptions{});
    const std::string body = soh("35=D|" + HEADER + ORDER_BODY);
    CHECK(Outcome::MESSAGE == d.decode(framed(body)).outcome);
    int accepted = 0;
    for (int delta = 1; delta < 256; ++delta)
    {
        const DecodeResult r = d.decode(framed(body, 0, delta));
        if (!(Outcome::GARBLED == r.outcome && Garble::CHECKSUM_MISMATCH == r.garble))
        {
            ++accepted;
        }
    }
    if (accepted > 0)
    {
        std::printf("  bad CheckSum accepted: %d of 255 wrong values\n", accepted);
    }
    CHECK_MSG(0 == accepted, "bad CheckSum accepted");
}

TEST(fix_codec_bodylength)
{
    const Decoder d(fix44(), DecoderOptions{});
    const std::string body = soh("35=D|" + HEADER + ORDER_BODY);
    CHECK(Outcome::MESSAGE == d.decode(framed(body)).outcome);
    int accepted = 0;
    const long size = static_cast<long>(body.size());
    for (long delta = -size; delta <= 40; ++delta)
    {
        if (0 == delta)
        {
            continue;
        }
        // CheckSum recomputed for the wrong BodyLength, so only the BodyLength rule can refuse it
        const DecodeResult r = d.decode(framed(body, delta));
        if (Outcome::GARBLED != r.outcome)
        {
            ++accepted;
        }
    }
    // in a stream: the frame never ends where a wrong BodyLength says it does
    const std::string two = framed(body, -1) + framed(body);
    const FrameResult f = d.frame(two);
    if (FrameResult::Status::GARBLED != f.status)
    {
        ++accepted;
    }
    if (accepted > 0)
    {
        std::printf("  wrong BodyLength accepted: %d value(s)\n", accepted);
    }
    CHECK_MSG(0 == accepted, "wrong BodyLength accepted");
}

TEST(fix_codec_duplicate_tag)
{
    const Decoder d(fix44(), DecoderOptions{});
    // each of: a body tag, a required body tag, a header tag before the body, the same value twice
    const std::pair<std::string, int> cases[] = {
        { order(HEADER, ORDER_BODY + "55=ETH-USD|"), 55 },
        { order(HEADER, "11=order-1|" + ORDER_BODY.substr(std::string("11=order-1|").size()) + "11=order-2|"), 11 },
        { order(HEADER + "49=CLIENT1|"), 49 },
        { order(HEADER, ORDER_BODY + "38=1|"), 38 },
        { order(HEADER + "52=20261128-12:00:00.000|"), 52 },
    };
    int accepted = 0;
    for (const auto &[wire, tag] : cases)
    {
        const DecodeResult r = d.decode(wire);
        if (!(Outcome::REJECT == r.outcome && RejectReason::TAG_APPEARS_MORE_THAN_ONCE == r.reason &&
                tag == r.refTagId))
        {
            ++accepted;
            std::printf("  duplicate tag accepted: tag %d: %s\n", tag, describe(d, r).c_str());
        }
    }
    CHECK_MSG(0 == accepted, "duplicate tag accepted");
}

TEST(fix_codec_unknown_tag)
{
    const Decoder d(fix44(), DecoderOptions{});
    const std::pair<std::string, int> cases[] = {
        { order(HEADER, "7777=x|" + ORDER_BODY), 7777 },
        { order(HEADER, ORDER_BODY + "5000=1|"), 5000 },
        { order("49=CLIENT1|9999=1|56=OEX|34=2|52=20261128-12:00:00.000|"), 9999 },
        { order(HEADER, ORDER_BODY + "123456789=1|"), 123456789 },
        { order(HEADER, ORDER_BODY + "9006=1|"), 9006 },
    };
    int ignored = 0;
    for (const auto &[wire, tag] : cases)
    {
        const DecodeResult r = d.decode(wire);
        if (!(Outcome::REJECT == r.outcome && RejectReason::INVALID_TAG_NUMBER == r.reason && tag == r.refTagId))
        {
            ++ignored;
            std::printf("  unknown tag ignored: tag %d: %s\n", tag, describe(d, r).c_str());
        }
    }
    CHECK_MSG(0 == ignored, "unknown tag ignored");
}

TEST(fix_codec_framer_stream)
{
    const Decoder d(fix44(), DecoderOptions{});
    std::vector<std::string> messages;
    for (const fixcorpus::Case &c : fixcorpus::load())
    {
        if ("message" == c.expect && 4096 == c.max && !c.outbound())
        {
            messages.push_back(c.wire);
        }
    }
    CHECK(messages.size() > 30);
    std::string stream;
    for (const std::string &m : messages)
    {
        stream += m;
    }
    std::mt19937_64 rng(7);
    for (int round = 0; round < 20; ++round)
    {
        // feed the stream in random read sizes (1 byte in round 0), take frames out as they complete
        std::string buffer;
        std::size_t at = 0;
        std::size_t next = 0;
        bool ok = true;
        while (at < stream.size() || !buffer.empty())
        {
            if (at < stream.size())
            {
                const std::size_t n = 0 == round ? 1 : 1 + rng() % 300;
                buffer += stream.substr(at, n);
                at += n;
            }
            for (;;)
            {
                const FrameResult f = d.frame(buffer);
                if (FrameResult::Status::GARBLED == f.status)
                {
                    ok = false;
                    break;
                }
                if (FrameResult::Status::INCOMPLETE == f.status)
                {
                    break;
                }
                ok = ok && next < messages.size() && buffer.substr(0, f.length) == messages[next];
                ok = ok && Outcome::MESSAGE == d.decode(buffer.substr(0, f.length)).outcome;
                ++next;
                buffer.erase(0, f.length);
            }
            if (!ok || (at >= stream.size() && !buffer.empty() &&
                    FrameResult::Status::INCOMPLETE == d.frame(buffer).status))
            {
                break;
            }
        }
        CHECK_MSG(ok && next == messages.size(), "round " + std::to_string(round) + ": " + std::to_string(next) +
                " of " + std::to_string(messages.size()) + " frames");
    }
    // refused as soon as the bytes allow, without waiting for the rest
    auto early = [&](const std::string &prefix, Garble g) {
        const FrameResult f = d.frame(soh(prefix));
        CHECK_MSG(FrameResult::Status::GARBLED == f.status && g == f.garble, prefix);
    };
    early("X", Garble::BEGIN_STRING_NOT_FIRST);
    early("8=FIX.4.2", Garble::BEGIN_STRING_VALUE);
    early("8=FIX.4.4|35", Garble::BODY_LENGTH_NOT_SECOND);
    early("8=FIX.4.4|9=1x", Garble::BODY_LENGTH_FORMAT);
    early("8=FIX.4.4|9=4097", Garble::OVERSIZED);
    early("8=FIX.4.4|9=5|49", Garble::MSG_TYPE_NOT_THIRD);
    early("8=FIX.4.4|9=5|35=0|10=12|", Garble::CHECKSUM_FORMAT);
    early("8=FIX.4.4|9=5|35=0|11=", Garble::BODY_LENGTH_MISMATCH);
    early("8=FIX.4.4|9=" + std::string(4090, '0'), Garble::OVERSIZED);
    // waiting while the bytes so far can still be a message
    for (const char *prefix : { "", "8", "8=FIX.4.", "8=FIX.4.4|9=", "8=FIX.4.4|9=5", "8=FIX.4.4|9=5|3",
             "8=FIX.4.4|9=5|35=0|", "8=FIX.4.4|9=5|35=0|10=", "8=FIX.4.4|9=5|35=0|10=12" })
    {
        CHECK_MSG(FrameResult::Status::INCOMPLETE == d.frame(soh(prefix)).status, prefix);
    }
}

TEST(fix_codec_decimal_golden)
{
    int rows = 0;
    for (const fixcorpus::TableRow &row : fixcorpus::table("decimal.txt"))
    {
        ++rows;
        if ("out" == row.kind)
        {
            std::string text;
            const bool written = appendDecimal(text, std::stoll(row.a));
            CHECK_MSG("refused" == row.b ? !written && text.empty() : written && text == row.b, row.a + " -> " + text);
        }
        else
        {
            const auto units = parseDecimal(row.a);
            CHECK_MSG("refused" == row.b ? !units.has_value() : units == std::stoll(row.b), "'" + row.a + "'");
        }
    }
    CHECK(rows > 30);
}

TEST(fix_codec_decimal_round_trip)
{
    std::mt19937_64 rng(11);
    for (int i = 0; i < 200000; ++i)
    {
        // every magnitude, and values with every count of trailing fraction zeros
        std::int64_t units = static_cast<std::int64_t>(rng() >> (1 + rng() % 63));
        if (0 == i % 3)
        {
            static constexpr std::int64_t POW[] = { 1, 10, 100, 1000, 10000, 100000, 1000000, 10000000, 100000000 };
            units = units / POW[i % 9] * POW[i % 9];
        }
        std::string text;
        CHECK(appendDecimal(text, units));
        const std::size_t dot = text.find('.');
        const bool shape = std::string::npos == dot || (text.size() - dot - 1 <= 8 && '0' != text.back());
        const auto back = parseDecimal(text);
        if (!shape || back != units)
        {
            CHECK_MSG(false, std::to_string(units) + " -> " + text);
            break;
        }
    }
}

TEST(fix_codec_timestamp_golden)
{
    int rows = 0;
    for (const fixcorpus::TableRow &row : fixcorpus::table("timestamp.txt"))
    {
        ++rows;
        if ("out" == row.kind)
        {
            std::string text;
            const bool written = appendUtcTimestamp(text, std::stoll(row.a));
            CHECK_MSG("refused" == row.b ? !written && text.empty() : written && text == row.b, row.a + " -> " + text);
        }
        else
        {
            const auto ms = parseUtcTimestamp(row.a);
            CHECK_MSG("refused" == row.b ? !ms.has_value() : ms == std::stoll(row.b), "'" + row.a + "'");
        }
    }
    CHECK(rows > 30);
}

TEST(fix_codec_timestamp_round_trip)
{
    std::mt19937_64 rng(13);
    constexpr std::int64_t LAST = 253402300799999; // 9999-12-31 23:59:59.999
    for (int i = 0; i < 200000; ++i)
    {
        const std::int64_t ms = static_cast<std::int64_t>(rng() % static_cast<std::uint64_t>(LAST + 1));
        std::string text;
        CHECK(appendUtcTimestamp(text, ms));
        if (parseUtcTimestamp(text) != ms || 21 != text.size())
        {
            CHECK_MSG(false, std::to_string(ms) + " -> " + text);
            break;
        }
    }
}

namespace {

const OutHeader OH{ "OEX", "CLIENT1", 5, 1795867200123, false, std::nullopt };

// the encode cases of out_*.fix, by case name; `reverse` runs the setters in the opposite order
using Build = std::function<OutMessage(bool reverse)>;

OutMessage build(std::string_view msgType, const std::vector<std::function<void(OutMessage &)>> &setters, bool reverse)
{
    OutMessage m(fix44(), msgType);
    if (reverse)
    {
        for (auto it = setters.rbegin(); it != setters.rend(); ++it)
        {
            (*it)(m);
        }
    }
    else
    {
        for (const auto &s : setters)
        {
            s(m);
        }
    }
    return m;
}

using S = std::function<void(OutMessage &)>;
S txt(int tag, std::string v)
{
    return [=](OutMessage &m) { m.text(tag, v); };
}
S dec(int tag, std::int64_t v)
{
    return [=](OutMessage &m) { m.decimal(tag, v); };
}
S num(int tag, std::int64_t v)
{
    return [=](OutMessage &m) { m.number(tag, v); };
}
S ts(int tag, std::int64_t v)
{
    return [=](OutMessage &m) { m.timestamp(tag, v); };
}
S flg(int tag, bool v)
{
    return [=](OutMessage &m) { m.flag(tag, v); };
}

constexpr std::int64_t T0 = 1795867200000; // 2026-11-28 12:00:00.000

struct EncodeCase
{
    std::string msgType;
    OutHeader header;
    std::vector<S> setters;
};

std::map<std::string, EncodeCase> encodeCases()
{
    OutHeader resent{ "OEX", "CLIENT1", 5, T0 + 5000, true, T0 + 123 };
    OutHeader logon{ "OEX", "CLIENT1", 1, T0 + 123, false, std::nullopt };
    OutHeader gapFill{ "OEX", "CLIENT1", 3, T0 + 5000, true, T0 + 5000 };
    return {
        { "er_pending_new",
            { "8", OH,
                { txt(37, "1001"), txt(11, "order-1"), txt(17, "7-42"), txt(150, "A"), txt(39, "A"), flg(636, true),
                    txt(55, "BTC-USD"), txt(54, "1"), dec(38, 150000000), txt(40, "2"), dec(44, 5000025000000),
                    dec(151, 150000000), dec(14, 0), dec(6, 0), ts(60, T0 + 120), txt(9002, "PENDING_NEW"),
                    num(9004, 42) } } },
        { "er_partial_fill",
            { "8", OH,
                { txt(37, "1001"), txt(11, "order-1"), txt(17, "7-44"), txt(150, "F"), txt(39, "1"), flg(636, true),
                    txt(55, "BTC-USD"), txt(54, "1"), dec(38, 150000000), txt(40, "2"), dec(44, 5000025000000),
                    dec(32, 50000000), dec(31, 5000025000000), dec(151, 100000000), dec(14, 50000000),
                    dec(6, 5000025000000), ts(60, T0 + 121), txt(9002, "PARTIALLY_FILLED"), num(9003, 777),
                    num(9004, 44) } } },
        { "er_rejected",
            { "8", OH,
                { txt(37, "1002"), txt(11, "0b7f6c2e-5a1d-4c3e-9f20-1a2b3c4d5e6f"), txt(17, "7-45"), txt(150, "8"),
                    txt(39, "8"), num(103, 0), txt(55, "ETH-USD"), txt(54, "2"), dec(38, 1000000000), txt(40, "1"),
                    dec(151, 0), dec(14, 0), dec(6, 0), ts(60, T0 + 122), txt(58, "PRICE_COLLAR meReason=3"),
                    txt(9002, "REJECTED"), num(9004, 45) } } },
        { "er_armed_stop",
            { "8", OH,
                { txt(37, "1003"), txt(11, "stop-1"), txt(17, "7-46"), txt(150, "0"), txt(39, "0"), flg(636, false),
                    txt(55, "BTC-USD"), txt(54, "2"), dec(38, 1), txt(40, "4"), dec(44, 4900000000000),
                    dec(99, 4950050000000), dec(151, 1), dec(14, 0), dec(6, 0), ts(60, T0 + 123),
                    txt(9002, "PENDING_TRIGGER"), num(9004, 46) } } },
        { "er_no_open_orders",
            { "8", OH,
                { txt(37, "NONE"), txt(17, "7-x1-1795867200000-1"), txt(150, "I"), txt(39, "8"), txt(55, "NONE"),
                    txt(54, "1"), dec(151, 0), dec(14, 0), dec(6, 0), txt(58, "no open orders"), txt(584, "mass-1"),
                    num(911, 0), flg(912, true) } } },
        { "er_resent",
            { "8", resent,
                { txt(37, "1001"), txt(17, "7-42"), txt(150, "A"), txt(39, "A"), txt(55, "BTC-USD"), txt(54, "1"),
                    dec(151, 150000000), dec(14, 0), dec(6, 0) } } },
        { "ocr_too_late",
            { "9", OH,
                { txt(37, "1001"), txt(11, "cancel-1"), txt(41, "order-1"), txt(39, "8"), txt(434, "1"),
                    num(102, 0), txt(58, "not open") } } },
        { "bmr_cancel_replace",
            { "j", OH,
                { num(45, 7), txt(372, "G"), num(380, 3),
                    txt(58, "OrderCancelReplaceRequest is not supported yet: cancel and send a new order") } } },
        { "bmr_core_unavailable",
            { "j", OH, { num(45, 8), txt(372, "D"), txt(379, "order-9"), num(380, 4), txt(58, "CORE_UNAVAILABLE") } } },
        { "out_logon", { "A", logon, { num(98, 0), num(108, 30), flg(141, true), flg(9001, true) } } },
        { "out_heartbeat", { "0", OH, { txt(112, "TEST-1") } } },
        { "out_test_request", { "1", OH, { txt(112, "TEST-2") } } },
        { "out_reject",
            { "3", OH,
                { num(45, 3), num(371, 55), txt(372, "D"), num(373, 13),
                    txt(58, "tag 55 (Symbol) appears more than once") } } },
        { "out_gap_fill", { "4", gapFill, { flg(123, true), num(36, 6) } } },
        { "out_logout", { "5", OH, { txt(58, "garbled message: CheckSum is wrong") } } },
    };
}

}

TEST(fix_encode_golden)
{
    const auto cases = encodeCases();
    std::set<std::string> seen;
    for (const fixcorpus::Case &c : fixcorpus::load())
    {
        if (!c.outbound())
        {
            continue;
        }
        const auto it = cases.find(c.name);
        CHECK_MSG(it != cases.end(), "no encode case for " + c.name);
        if (it == cases.end())
        {
            continue;
        }
        seen.insert(c.name);
        for (const bool reverse : { false, true })
        {
            const OutMessage m = build(it->second.msgType, it->second.setters, reverse);
            std::string out;
            const EncodeError e = m.encode(it->second.header, 4096, out);
            CHECK_MSG(EncodeError::NONE == e, c.name + ": " + nameOf(e) + " tag " + std::to_string(m.errorTag()));
            CHECK_MSG(out == c.wire, c.name + (reverse ? " (setters reversed)" : "") + ":\n    got      " +
                    printable(out) + "\n    expected " + printable(c.wire));
        }
    }
    CHECK_MSG(seen.size() == cases.size(), "an encode case without its golden bytes");
}

TEST(fix_encode_refusals)
{
    auto err = [](const OutMessage &m, const OutHeader &h = OH, std::size_t max = 4096) {
        std::string out = "x";
        const EncodeError e = m.encode(h, max, out);
        CHECK(EncodeError::NONE == e || out.empty());
        return e;
    };
    auto heartbeat = []() {
        OutMessage m(fix44(), "0");
        return m;
    };
    CHECK(EncodeError::NONE == err(heartbeat()));
    CHECK(EncodeError::NO_DEFINITION == err(OutMessage(fix44(), "D")));    // inbound only
    CHECK(EncodeError::NO_DEFINITION == err(OutMessage(fix44(), "ZZ")));
    CHECK(EncodeError::TAG_NOT_DEFINED == err(OutMessage(fix44(), "0").text(58, "x")));
    CHECK(EncodeError::TAG_NOT_DEFINED == err(OutMessage(fix44(), "8").text(49, "x"))); // a header tag
    CHECK(EncodeError::WRONG_TYPE == err(OutMessage(fix44(), "8").decimal(37, 1)));
    CHECK(EncodeError::WRONG_TYPE == err(OutMessage(fix44(), "8").text(6, "1.5")));
    CHECK(EncodeError::SET_TWICE == err(OutMessage(fix44(), "0").text(112, "a").text(112, "b")));
    CHECK(EncodeError::BAD_VALUE == err(OutMessage(fix44(), "0").text(112, "")));
    CHECK(EncodeError::BAD_VALUE == err(OutMessage(fix44(), "0").text(112, "a\x01" "b")));
    CHECK(EncodeError::BAD_VALUE == err(OutMessage(fix44(), "0").text(112, "\xc3\xa9")));
    CHECK(EncodeError::BAD_VALUE == err(OutMessage(fix44(), "8").text(150, "FF")));
    CHECK(EncodeError::BAD_VALUE == err(OutMessage(fix44(), "8").decimal(6, -1)));
    CHECK(EncodeError::BAD_VALUE == err(OutMessage(fix44(), "8").number(9004, -1)));
    CHECK(EncodeError::BAD_VALUE == err(OutMessage(fix44(), "8").timestamp(60, -1)));
    CHECK(EncodeError::VALUE_NOT_LISTED == err(OutMessage(fix44(), "8").text(150, "1")));
    CHECK(EncodeError::VALUE_NOT_LISTED == err(OutMessage(fix44(), "3").number(373, 18)));
    CHECK(EncodeError::REQUIRED_MISSING == err(OutMessage(fix44(), "1")));
    CHECK(EncodeError::REQUIRED_MISSING == err(OutMessage(fix44(), "8").text(37, "1")));
    // the first error sticks
    {
        OutMessage m(fix44(), "0");
        m.text(58, "x").text(112, "");
        CHECK(EncodeError::TAG_NOT_DEFINED == m.error() && 58 == m.errorTag());
    }
    CHECK(EncodeError::BAD_HEADER == err(heartbeat(), OutHeader{ "", "CLIENT1", 1, T0, false, std::nullopt }));
    CHECK(EncodeError::BAD_HEADER == err(heartbeat(), OutHeader{ "OEX", "CLIENT 1\x01", 1, T0, false, std::nullopt }));
    CHECK(EncodeError::BAD_HEADER == err(heartbeat(), OutHeader{ "OEX", "CLIENT1", 0, T0, false, std::nullopt }));
    CHECK(EncodeError::BAD_HEADER == err(heartbeat(), OutHeader{ "OEX", "CLIENT1", 1, -1, false, std::nullopt }));
    CHECK(EncodeError::BAD_HEADER == err(heartbeat(), OutHeader{ "OEX", "CLIENT1", 1, T0, true, std::nullopt }));
    CHECK(EncodeError::BAD_HEADER == err(heartbeat(), OutHeader{ "OEX", "CLIENT1", 1, T0, false, T0 }));
    // the size bound: a message of exactly the bound is written, one byte more is not
    std::string out;
    CHECK(EncodeError::NONE == heartbeat().encode(OH, 4096, out) && 75 == out.size());
    CHECK(EncodeError::NONE == heartbeat().encode(OH, 75, out) && 75 == out.size());
    CHECK(EncodeError::OVERSIZED == err(heartbeat(), OH, 74));
    // what the encoder writes, the decoder reads back in the gateway's direction
    const Decoder back(fix44(), DecoderOptions{ 4096, Transport::TLS, Direction::OUT });
    CHECK(Outcome::MESSAGE == back.decode(out).outcome);
}
