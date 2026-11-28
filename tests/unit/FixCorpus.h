#ifndef GATEWAY_TESTS_FIX_CORPUS_H
#define GATEWAY_TESTS_FIX_CORPUS_H

#include <algorithm>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <optional>
#include <string>
#include <utility>
#include <vector>

// The reader of tests/golden/fix44 (the format is in the head of every .fix file).

namespace fixcorpus {

struct Case
{
    std::string file;
    std::string name;
    std::vector<std::string> rows;
    std::size_t max = 4096;
    std::string wire;
    std::string expect; // message, reject, garbled, unsupported
    int reason = -1;
    int refTag = -1;
    std::string garble;
    std::optional<std::string> text;
    std::optional<std::string> msgType;
    std::optional<std::string> seq; // a number or "none"
    std::vector<std::pair<int, std::string>> fields;
    std::vector<std::pair<int, std::int64_t>> numbers;
    std::vector<int> ignored;
    bool outbound() const { return file.rfind("out_", 0) == 0; }
};

inline std::string unescape(const std::string &s)
{
    std::string out;
    for (std::size_t i = 0; i < s.size(); ++i)
    {
        if ('|' == s[i])
        {
            out += '\x01';
        }
        else if ('\\' == s[i] && i + 3 < s.size() && 'x' == s[i + 1])
        {
            out += static_cast<char>(std::stoi(s.substr(i + 2, 2), nullptr, 16));
            i += 3;
        }
        else
        {
            out += s[i];
        }
    }
    return out;
}

inline std::string goldenDir()
{
    return GW_FIX_GOLDEN_DIR;
}

inline std::vector<std::string> lines(const std::string &path)
{
    std::ifstream in(path, std::ios::binary);
    std::vector<std::string> out;
    for (std::string line; std::getline(in, line);)
    {
        out.push_back(line);
    }
    return out;
}

// every case of every .fix file, files in name order; a malformed line is fatal (the corpus is input to every check)
inline std::vector<Case> load()
{
    std::vector<std::string> files;
    for (const auto &e : std::filesystem::directory_iterator(goldenDir()))
    {
        if (".fix" == e.path().extension())
        {
            files.push_back(e.path().filename().string());
        }
    }
    std::sort(files.begin(), files.end());
    std::vector<Case> cases;
    for (const std::string &file : files)
    {
        int lineNo = 0;
        for (const std::string &line : lines(goldenDir() + "/" + file))
        {
            ++lineNo;
            if (line.empty() || '#' == line[0])
            {
                continue;
            }
            const std::size_t sp = line.find(' ');
            const std::string key = line.substr(0, sp);
            const std::string rest = std::string::npos == sp ? std::string() : line.substr(sp + 1);
            auto bad = [&]() {
                std::fprintf(stderr, "corpus %s:%d: cannot read '%s'\n", file.c_str(), lineNo, line.c_str());
                std::exit(2);
            };
            if ("case" == key)
            {
                cases.push_back(Case{});
                cases.back().file = file;
                cases.back().name = rest;
                continue;
            }
            if (cases.empty() || cases.back().file != file)
            {
                bad();
            }
            Case &c = cases.back();
            if ("row" == key)
            {
                c.rows.push_back(rest);
            }
            else if ("max" == key)
            {
                c.max = std::stoul(rest);
            }
            else if ("wire" == key)
            {
                c.wire = unescape(rest);
            }
            else if ("expect" == key)
            {
                const std::size_t a = rest.find(' ');
                c.expect = rest.substr(0, a);
                if ("reject" == c.expect)
                {
                    const std::size_t b = rest.find(' ', a + 1);
                    if (std::string::npos == a || std::string::npos == b)
                    {
                        bad();
                    }
                    c.reason = std::stoi(rest.substr(a + 1, b - a - 1));
                    c.refTag = std::stoi(rest.substr(b + 1));
                }
                else if ("garbled" == c.expect)
                {
                    c.garble = rest.substr(a + 1);
                }
                else if ("message" != c.expect && "unsupported" != c.expect)
                {
                    bad();
                }
            }
            else if ("text" == key)
            {
                c.text = rest;
            }
            else if ("msgtype" == key)
            {
                c.msgType = rest;
            }
            else if ("seq" == key)
            {
                c.seq = rest;
            }
            else if ("field" == key)
            {
                const std::size_t a = rest.find(' ');
                if (std::string::npos == a)
                {
                    bad();
                }
                c.fields.emplace_back(std::stoi(rest.substr(0, a)), unescape(rest.substr(a + 1)));
            }
            else if ("ignored" == key)
            {
                c.ignored.push_back(std::stoi(rest));
            }
            else if ("number" == key)
            {
                const std::size_t a = rest.find(' ');
                if (std::string::npos == a)
                {
                    bad();
                }
                c.numbers.emplace_back(std::stoi(rest.substr(0, a)), std::stoll(rest.substr(a + 1)));
            }
            else
            {
                bad();
            }
        }
    }
    return cases;
}

// A .txt table line "<kind> <a> <b>" where <a> may hold spaces (split at the last space).
struct TableRow
{
    std::string kind;
    std::string a;
    std::string b;
};

inline std::vector<TableRow> table(const std::string &name)
{
    std::vector<TableRow> rows;
    for (const std::string &line : lines(goldenDir() + "/" + name))
    {
        if (line.empty() || '#' == line[0])
        {
            continue;
        }
        const std::size_t first = line.find(' ');
        const std::size_t last = line.rfind(' ');
        if (std::string::npos == first || first == last)
        {
            std::fprintf(stderr, "table %s: cannot read '%s'\n", name.c_str(), line.c_str());
            std::exit(2);
        }
        rows.push_back(
            TableRow{ line.substr(0, first), line.substr(first + 1, last - first - 1), line.substr(last + 1) });
    }
    return rows;
}

}

#endif
