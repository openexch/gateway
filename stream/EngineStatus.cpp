#include "EngineStatus.h"

#include <algorithm>
#include <charconv>
#include <set>
#include <utility>

#include "gateway/build_info.h"
#include "gateway/common/Api.h"

namespace openexchange { namespace gateway { namespace stream { namespace engine {

namespace {

constexpr std::int64_t MICROS_PER_MILLI = 1000;
constexpr std::int64_t MICROS_PER_SECOND = 1'000'000;
// A snapshot's age is whole seconds and moves while the snapshot does not: two rounds name the same snapshot when
// their derived times are within 2 s of each other (the age's truncation and the poll's jitter).
constexpr std::int64_t AGE_SLACK_US = 1'999'000;
// <prefix>cluster_role of a leader.
constexpr std::int64_t LEADER_ROLE_CODE = 2;
// How far a node's clock may be ahead of this process's before its time is no time.
constexpr std::int64_t MAX_CLOCK_AHEAD_MS = 60'000;

bool parseInt(std::string_view text, std::int64_t &out)
{
    if (text.empty())
    {
        return false;
    }
    const char *first = text.data();
    const char *last = text.data() + text.size();
    const auto r = std::from_chars(first, last, out);
    return r.ec == std::errc() && r.ptr == last;
}

std::string num(const std::optional<std::int64_t> &v)
{
    return v ? std::to_string(*v) : std::string("null");
}

std::string str(const std::optional<std::string> &v)
{
    return v ? api::quote(*v) : std::string("null");
}

std::string boolean(const std::optional<bool> &v)
{
    return v ? (*v ? "true" : "false") : "null";
}

std::string machineJson(const std::optional<NodeMachine> &m)
{
    return m ? "{\"type\":" + str(m->type) + ",\"vcpu\":" + num(m->vcpu) + ",\"memoryMiB\":" + num(m->memoryMiB) +
            ",\"zone\":" + str(m->zone) + "}"
             : std::string("null");
}

std::string ids(const std::vector<std::int64_t> &v)
{
    std::string out = "[";
    for (std::size_t i = 0; i < v.size(); ++i)
    {
        out += (i ? "," : "") + std::to_string(v[i]);
    }
    return out + "]";
}

std::optional<std::string> roleName(const std::string &role)
{
    if ("LEADER" == role)
    {
        return std::string("leader");
    }
    if ("FOLLOWER" == role)
    {
        return std::string("follower");
    }
    if ("CANDIDATE" == role)
    {
        return std::string("candidate");
    }
    return std::nullopt;
}

}

namespace {

// A snapshot state hash is the engine's unsigned decimal; anything else (a sentinel such as -1, a word, an empty text) is
// not a hash.
bool isDigits(const std::string &text)
{
    if (text.empty())
    {
        return false;
    }
    for (const char c : text)
    {
        if (c < '0' || c > '9')
        {
            return false;
        }
    }
    return true;
}

}

std::optional<HealthBody> parseHealth(std::string_view body)
{
    HealthBody h;
    std::size_t i = 0;
    while (i < body.size())
    {
        while (i < body.size() && (' ' == body[i] || '\n' == body[i] || '\r' == body[i] || '\t' == body[i]))
        {
            i++;
        }
        std::size_t j = i;
        while (j < body.size() && ' ' != body[j] && '\n' != body[j] && '\r' != body[j] && '\t' != body[j])
        {
            j++;
        }
        const std::string_view token = body.substr(i, j - i);
        i = j;
        const std::size_t eq = token.find('=');
        if (eq == std::string_view::npos || 0 == eq)
        {
            continue;
        }
        const std::string_view key = token.substr(0, eq);
        const std::string_view value = token.substr(eq + 1);
        std::int64_t v = 0;
        if ("role" == key)
        {
            h.role = std::string(value);
        }
        else if ("recovery" == key)
        {
            h.recovery = std::string(value);
        }
        else if ("version" == key)
        {
            h.version = value.empty() ? std::nullopt : std::optional<std::string>(std::string(value));
        }
        else if ("build" == key)
        {
            h.build = value.empty() ? std::nullopt : std::optional<std::string>(std::string(value));
        }
        else if (parseInt(value, v))
        {
            // -1 is the probe's "unknown"
            const std::optional<std::int64_t> known = v < 0 ? std::nullopt : std::optional<std::int64_t>(v);
            if ("term" == key)
            {
                h.term = known;
            }
            else if ("elections" == key)
            {
                h.elections = known;
            }
            else if ("applied" == key)
            {
                h.applied = known;
            }
            else if ("commit" == key)
            {
                h.commit = known;
            }
        }
    }
    if (!h.role)
    {
        return std::nullopt;
    }
    return h;
}

std::map<std::string, std::string> parseMetrics(std::string_view body)
{
    std::map<std::string, std::string> out;
    std::size_t start = 0;
    while (start < body.size())
    {
        std::size_t end = body.find('\n', start);
        if (end == std::string_view::npos)
        {
            end = body.size();
        }
        std::string_view line = body.substr(start, end - start);
        start = end + 1;
        if (!line.empty() && '\r' == line.back())
        {
            line.remove_suffix(1);
        }
        if (line.empty() || '#' == line.front())
        {
            continue;
        }
        const std::size_t space = line.find(' ');
        if (space == std::string_view::npos || 0 == space)
        {
            continue;
        }
        const std::string_view name = line.substr(0, space);
        if (name.find('{') != std::string_view::npos)
        {
            continue; // labelled
        }
        std::string_view value = line.substr(space + 1);
        const std::size_t more = value.find(' ');
        if (more != std::string_view::npos)
        {
            value = value.substr(0, more); // a timestamp after the value
        }
        if (!value.empty())
        {
            out[std::string(name)] = std::string(value);
        }
    }
    return out;
}

std::vector<SnapshotImage> parseSnapshotImages(std::string_view body, std::string_view name)
{
    constexpr std::string_view PRODUCER = "producer=\"";
    std::vector<SnapshotImage> out;
    std::size_t start = 0;
    while (start < body.size())
    {
        const std::size_t end = std::min(body.find('\n', start), body.size());
        std::string_view line = body.substr(start, end - start);
        start = end + 1;
        if (!line.empty() && '\r' == line.back())
        {
            line.remove_suffix(1);
        }
        if (line.size() <= name.size() || line.substr(0, name.size()) != name || '{' != line[name.size()])
        {
            continue;
        }
        const std::size_t close = line.find("} ");
        const std::string_view labels = line.substr(0, close);
        const std::size_t at = labels.find(PRODUCER);
        if (close == std::string_view::npos || at == std::string_view::npos)
        {
            return {};
        }
        std::string_view producer = labels.substr(at + PRODUCER.size());
        producer = producer.substr(0, producer.find('"'));
        SnapshotImage image;
        image.digest = std::string(line.substr(close + 2));
        if (producer.size() < 2 || ('F' != producer[0] && 'R' != producer[0]) ||
            !parseInt(producer.substr(1), image.id) || image.id < 0 || !isDigits(image.digest))
        {
            return {};
        }
        image.kind = producer[0];
        out.push_back(std::move(image));
    }
    return out;
}

std::optional<std::int64_t> metricInt(const std::map<std::string, std::string> &metrics, const std::string &name)
{
    const auto it = metrics.find(name);
    std::int64_t v = 0;
    if (it == metrics.end() || !parseInt(it->second, v))
    {
        return std::nullopt;
    }
    return v;
}

ClusterModel::ClusterModel(Flavor flavor, std::vector<NodeEndpointSpec> nodes) :
    m_flavor(flavor), m_prefix(Flavor::CORE == flavor ? "core_" : "match_"), m_specs(std::move(nodes))
{
    for (const NodeEndpointSpec &s : m_specs)
    {
        NodeView v;
        v.id = s.memberId;
        m_nodes.push_back(std::move(v)); // never polled yet: every value null
    }
}

const char *ClusterModel::key() const noexcept
{
    return Flavor::CORE == m_flavor ? "core" : "matchingEngine";
}

const NodeView *ClusterModel::leader() const noexcept
{
    if (!m_leaderId)
    {
        return nullptr;
    }
    for (const NodeView &n : m_nodes)
    {
        if (n.id == *m_leaderId)
        {
            return &n;
        }
    }
    return nullptr;
}

NodeView ClusterModel::readNode(const NodeEndpointSpec &spec, const NodeSample &s, std::int64_t nowUs,
    const NodeView *before)
{
    NodeView v;
    v.id = spec.memberId;
    // `error` is a fixed code; the text, which can name hosts and addresses, goes only to errorDetail (never rendered)
    auto fail = [&v](const char *code, std::string detail) {
        v.error = std::string(code);
        v.errorDetail = std::move(detail);
    };
    const char *failed = s.failure.empty() ? node_error::UNREACHABLE : s.failure.c_str();
    if (!s.healthAnswered && !s.metricsAnswered)
    {
        v.role = std::string("unreachable");
        fail(failed, s.error.empty() ? std::string("no answer") : s.error);
        return v;
    }
    if (!s.healthAnswered || !s.metricsAnswered || 200 != s.metricsStatus)
    {
        if (!s.healthAnswered || !s.metricsAnswered)
        {
            fail(s.failure.empty() ? node_error::BAD_ANSWER : failed,
                std::string(!s.healthAnswered ? "/health" : "/metrics") + " did not answer" +
                    (s.error.empty() ? std::string() : ": " + s.error));
        }
        else
        {
            fail(node_error::BAD_ANSWER, "/metrics answered " + std::to_string(s.metricsStatus));
        }
        return v;
    }
    const std::optional<HealthBody> h = parseHealth(s.healthBody);
    const std::map<std::string, std::string> m = parseMetrics(s.metricsBody);
    const std::optional<std::int64_t> member = metricInt(m, m_prefix + "member_id");
    if (!h)
    {
        fail(node_error::BAD_ANSWER, "/health body is not a node probe");
        return v;
    }
    if (!member || *member != spec.memberId)
    {
        if (member)
        {
            fail(node_error::WRONG_MEMBER, "the endpoint reports member id " + std::to_string(*member));
        }
        else
        {
            fail(node_error::BAD_ANSWER, "the endpoint reports no " + m_prefix + "member_id");
        }
        return v;
    }
    v.role = roleName(h->role.value_or(""));
    if (!v.role)
    {
        fail(node_error::BAD_ANSWER, "unknown role " + h->role.value_or(""));
    }
    v.live = 200 == s.healthStatus;
    v.recovery = h->recovery;
    v.term = h->term;
    v.commitPosition = h->commit;
    v.appliedPosition = h->applied;
    v.version = h->version;
    v.buildCommit = h->build;
    {
        const std::optional<std::int64_t> pos = metricInt(m, m_prefix + "snapshot_last_log_position");
        v.snapshot.position = pos && *pos >= 0 ? pos : std::nullopt;
    }
    if (Flavor::CORE == m_flavor)
    {
        v.feedCursor = metricInt(m, "core_feed_cursor");
    }
    else
    {
        const std::optional<std::int64_t> next = metricInt(m, "match_engine_next_journal_seq");
        v.nextJournalSeq = next && *next > 0 ? next : std::nullopt;
    }
    const std::optional<std::int64_t> age = metricInt(m, m_prefix + "snapshot_age_seconds");
    // an age older than the epoch is no time (and would overflow age x 10^6): the snapshot's time stays null
    if (age && *age >= 0 && *age <= nowUs / MICROS_PER_SECOND)
    {
        // the time is fixed when the snapshot is first seen (the age moves every second; the snapshot does not)
        const std::int64_t takenUs = nowUs - *age * MICROS_PER_SECOND;
        const bool same = nullptr != before && before->snapshot.atUs &&
            (v.snapshot.position ? before->snapshot.position == v.snapshot.position
                                 : !before->snapshot.position && *before->snapshot.atUs <= takenUs + AGE_SLACK_US &&
                                       *before->snapshot.atUs >= takenUs - AGE_SLACK_US);
        v.snapshot.atUs = same ? before->snapshot.atUs : std::optional<std::int64_t>(takenUs);
    }
    const auto hash = m.find(m_prefix + "snapshot_state_hash");
    if (hash != m.end() && isDigits(hash->second))
    {
        v.snapshot.stateHash = hash->second;
        v.snapshot.kind = std::string("full");
    }
    else if (v.snapshot.position && 1 == metricInt(m, m_prefix + "snapshot_mode").value_or(0))
    {
        v.snapshot.kind = std::string("stub");
    }
    const std::optional<std::int64_t> images = metricInt(m, m_prefix + "snapshot_images_position");
    if (images && *images >= 0)
    {
        v.imagesPosition = images;
        v.imagesConflict = 0 != metricInt(m, m_prefix + "snapshot_images_conflict").value_or(0);
        v.images = parseSnapshotImages(s.metricsBody, m_prefix + "snapshot_image_digest");
    }
    // role and time come from one answer: a node that has just lost the lead names no leadership
    const std::optional<std::int64_t> since = metricInt(m, m_prefix + "cluster_role_since_ms");
    if (LEADER_ROLE_CODE == metricInt(m, m_prefix + "cluster_role").value_or(-1) && since && *since > 0 &&
        *since <= nowUs / MICROS_PER_MILLI + MAX_CLOCK_AHEAD_MS)
    {
        v.leaderSinceUs = *since * MICROS_PER_MILLI;
    }
    return v;
}

std::optional<std::string> snapshotAgreement(const std::vector<NodeView> &nodes, std::int64_t position,
    std::vector<std::int64_t> &diverged)
{
    diverged.clear();
    std::map<std::string, std::vector<std::int64_t>> byHash;
    std::size_t reported = 0;
    for (const NodeView &n : nodes)
    {
        if (n.snapshot.position && *n.snapshot.position == position && n.snapshot.stateHash)
        {
            byHash[*n.snapshot.stateHash].push_back(n.id);
            reported++;
        }
    }
    if (reported < 2)
    {
        return std::nullopt;
    }
    if (1 == byHash.size())
    {
        return std::string("matched");
    }
    // the reference: the most common hash; a tie goes to the hash of the lowest id among the tied
    const std::string *reference = nullptr;
    std::size_t best = 0;
    std::int64_t bestLowest = 0;
    for (const auto &[hash, members] : byHash)
    {
        const std::int64_t lowest = *std::min_element(members.begin(), members.end());
        if (members.size() > best || (members.size() == best && lowest < bestLowest))
        {
            reference = &hash;
            best = members.size();
            bestLowest = lowest;
        }
    }
    for (const auto &[hash, members] : byHash)
    {
        if (&hash != reference)
        {
            diverged.insert(diverged.end(), members.begin(), members.end());
        }
    }
    std::sort(diverged.begin(), diverged.end());
    return std::string("diverged");
}

void ClusterModel::deriveSnapshot()
{
    m_snapshot = SnapshotView{};
    m_diverged.clear();
    m_divergedReplicas.clear();
    m_comparedPosition.reset();
    for (const NodeView &n : m_nodes)
    {
        if (n.snapshot.position && (!m_snapshot.position || *n.snapshot.position > *m_snapshot.position))
        {
            m_snapshot.position = n.snapshot.position;
            m_snapshot.atUs = n.snapshot.atUs;
        }
    }
    if (!m_snapshot.position)
    {
        // an engine without snapshot positions (the matching engine): the newest snapshot time any node reports
        for (const NodeView &n : m_nodes)
        {
            if (n.snapshot.atUs && (!m_snapshot.atUs || *n.snapshot.atUs > *m_snapshot.atUs))
            {
                m_snapshot.atUs = n.snapshot.atUs;
            }
        }
        return;
    }
    m_snapshot.agreement = snapshotAgreement(m_nodes, *m_snapshot.position, m_diverged);
    if (!m_snapshot.agreement)
    {
        deriveImageAgreement();
        return;
    }
    m_comparedPosition = m_snapshot.position;
    for (NodeView &n : m_nodes)
    {
        if (!m_snapshot.agreement || !n.snapshot.position || *n.snapshot.position != *m_snapshot.position ||
            !n.snapshot.stateHash)
        {
            continue;
        }
        const bool off = std::find(m_diverged.begin(), m_diverged.end(), n.id) != m_diverged.end();
        n.snapshot.agreement = std::string(off ? "diverged" : "matched");
    }
}

// Shadow mode: the members' snapshots are stubs, so the images their producers wrote are what can agree or differ.
void ClusterModel::deriveImageAgreement()
{
    std::optional<std::int64_t> position;
    for (const NodeView &n : m_nodes)
    {
        if (n.imagesPosition && !n.images.empty() && (!position || *n.imagesPosition > *position))
        {
            position = n.imagesPosition;
        }
    }
    if (!position)
    {
        return;
    }
    using Producer = std::pair<char, std::int64_t>;
    std::set<Producer> producers;
    std::map<std::string, std::set<Producer>> byDigest;
    bool conflict = false;
    for (const NodeView &n : m_nodes)
    {
        if (n.imagesPosition != position)
        {
            continue;
        }
        conflict = conflict || n.imagesConflict;
        for (const SnapshotImage &i : n.images)
        {
            producers.insert({ i.kind, i.id });
            byDigest[i.digest].insert({ i.kind, i.id });
        }
    }
    const bool matched = 1 == byDigest.size() && !conflict;
    if (matched && producers.size() < 2)
    {
        return; // one producer's image proves nothing
    }
    m_comparedPosition = position;
    m_snapshot.agreement = std::string(matched ? "matched" : "diverged");
    std::set<Producer> diverged;
    if (!matched)
    {
        std::size_t best = 0;
        for (const auto &[digest, by] : byDigest)
        {
            best = std::max(best, by.size());
        }
        const auto holdsMost = [best](const auto &d) { return d.second.size() == best; };
        // one digest here is a conflict in something else than the state: it does not say which image is wrong
        const bool majority = byDigest.size() > 1 && 1 == std::count_if(byDigest.begin(), byDigest.end(), holdsMost);
        for (const auto &[digest, by] : byDigest)
        {
            if (!majority || by.size() != best)
            {
                diverged.insert(by.begin(), by.end());
            }
        }
    }
    for (const auto &[kind, id] : diverged)
    {
        ('F' == kind ? m_diverged : m_divergedReplicas).push_back(id);
    }
    // the row of a node that wrote one of these images at its own snapshot's position
    for (NodeView &n : m_nodes)
    {
        if (n.snapshot.position != position || n.snapshot.stateHash)
        {
            continue;
        }
        for (const auto &[digest, by] : byDigest)
        {
            if (0 != by.count({ 'F', n.id }))
            {
                n.snapshot.stateHash = digest;
                n.snapshot.agreement = std::string(0 != diverged.count({ 'F', n.id }) ? "diverged" : "matched");
            }
        }
    }
}

// The present leader's own account of when it took the lead. What this process saw of the change stays beside it.
void ClusterModel::deriveLastElection(const NodeView &lead)
{
    if (!lead.leaderSinceUs || !m_term)
    {
        return;
    }
    if (!m_lastElection || m_lastElection->leaderId != m_leaderId || m_lastElection->term != m_term ||
        m_lastElection->previousTerm == m_term) // the old leader came back in its own term: that elected nobody
    {
        m_lastElection = Election{};
        m_lastElection->phase = "end";
        m_lastElection->term = m_term;
        m_lastElection->leaderId = m_leaderId;
    }
    m_lastElection->observedAtUs = *lead.leaderSinceUs;
}

std::vector<Election> ClusterModel::ingest(const std::vector<NodeSample> &round, std::int64_t nowUs)
{
    std::vector<NodeView> next;
    next.reserve(m_specs.size());
    for (std::size_t i = 0; i < m_specs.size(); ++i)
    {
        const NodeView *before = i < m_nodes.size() ? &m_nodes[i] : nullptr;
        next.push_back(readNode(m_specs[i], i < round.size() ? round[i] : NodeSample{}, nowUs, before));
    }
    m_nodes = std::move(next);
#ifdef GW_NC_ENGINE_INFER_FROM_LEADER
    // test-only control: a node that did not answer is shown as the leader's follower (health inferred from the leader)
    bool someLeader = false;
    for (const NodeView &n : m_nodes)
    {
        someLeader = someLeader || (n.role && "leader" == *n.role);
    }
    for (NodeView &n : m_nodes)
    {
        if (someLeader && n.role && "unreachable" == *n.role)
        {
            n.role = std::string("follower");
            n.error.reset();
            n.errorDetail.reset();
        }
    }
#endif

    // the leader: the live node that says it leads (two: the higher term; the same term twice is a conflict -> null).
    // A node whose /health is not live keeps reporting the role of its last evidence, so a stuck ex-leader's claim is
    // shown on its own row and never becomes the cluster's leader.
    m_leaderId.reset();
    m_term.reset();
    bool conflict = false;
    for (const NodeView &n : m_nodes)
    {
        if (!n.role || "leader" != *n.role || !n.live.value_or(false))
        {
            continue;
        }
        const std::int64_t t = n.term.value_or(-1);
        if (!m_leaderId || t > m_term.value_or(-1))
        {
            m_leaderId = n.id;
            m_term = n.term;
            conflict = false;
        }
        else if (t == m_term.value_or(-1))
        {
            conflict = true;
        }
    }
    if (conflict)
    {
        m_leaderId.reset();
        m_term.reset();
    }
    const NodeView *lead = leader();
    for (NodeView &n : m_nodes)
    {
        if (nullptr != lead && lead->commitPosition && n.appliedPosition)
        {
            // raw: two answers sampled at different instants, so a node polled after the leader can read negative
            n.behindBytes = *lead->commitPosition - *n.appliedPosition;
        }
    }
    deriveSnapshot();

    // elections
    std::vector<Election> events;
    if (m_leaderId)
    {
        const bool other = m_knownLeader &&
            (*m_leaderId != *m_knownLeader || (m_term && m_knownTerm && *m_term > *m_knownTerm));
        if (m_knownLeader && (other || m_electionOpen))
        {
            Election e;
            e.phase = "end";
            e.observedAtUs = nowUs;
            e.previousTerm = m_knownTerm;
            e.previousLeaderId = m_knownLeader;
            e.term = m_term;
            e.leaderId = m_leaderId;
            e.observedGapMs = (nowUs - m_knownLeaderSeenUs) / MICROS_PER_MILLI; // a duration: milliseconds
            events.push_back(e);
            m_lastElection = e;
            m_electionOpen = false;
        }
        m_knownLeader = m_leaderId;
        m_knownTerm = m_term;
        m_knownLeaderCommit = nullptr != lead ? lead->commitPosition : std::nullopt;
        m_knownLeaderSeenUs = nowUs;
        deriveLastElection(*lead);
    }
    else if (m_knownLeader && !m_electionOpen && !conflict)
    {
        Election e;
        bool electing = false;
        for (const NodeView &n : m_nodes)
        {
            const bool candidate = n.role && "candidate" == *n.role;
            electing = electing || candidate || (n.recovery && "election" == *n.recovery);
            if (candidate)
            {
                e.candidates.push_back(n.id);
            }
        }
        if (electing)
        {
            e.phase = "start";
            e.observedAtUs = nowUs;
            e.previousTerm = m_knownTerm;
            e.previousLeaderId = m_knownLeader;
            e.lastCommitPosition = m_knownLeaderCommit;
            events.push_back(e);
            m_electionOpen = true;
        }
    }
    return events;
}

std::string ClusterModel::json() const
{
    std::string out = "{\"configured\":" + std::string(m_specs.empty() ? "false" : "true") + ",\"term\":" + num(m_term) +
        ",\"leaderId\":" + num(m_leaderId) + ",\"nodes\":[";
    for (std::size_t i = 0; i < m_nodes.size(); ++i)
    {
        const NodeView &n = m_nodes[i];
        out += (i ? ",{" : "{");
        out += "\"id\":" + std::to_string(n.id) + ",\"machine\":" + machineJson(m_specs[i].machine) +
            ",\"role\":" + str(n.role) + ",\"live\":" + boolean(n.live) +
            ",\"recovery\":" + str(n.recovery) + ",\"term\":" + num(n.term) + ",\"commitPosition\":" +
            num(n.commitPosition) + ",\"appliedPosition\":" + num(n.appliedPosition) + ",\"behindBytes\":" +
            num(n.behindBytes) + ",\"entriesBehind\":null,\"snapshot\":{\"position\":" + num(n.snapshot.position) +
            ",\"atUs\":" + num(n.snapshot.atUs) + ",\"stateHash\":" + str(n.snapshot.stateHash) + ",\"agreement\":" +
            str(n.snapshot.agreement) + ",\"kind\":" + str(n.snapshot.kind) + "},\"version\":" + str(n.version) + ",\"buildCommit\":" + str(n.buildCommit) +
            ",\"error\":" +
#ifdef GW_NC_ENGINE_ERROR_TEXT
            str(n.errorDetail ? n.errorDetail : n.error) + "}"; // test-only control: the failure text in the frame
#else
            str(n.error) + "}";
#endif
    }
    out += "],\"lastElection\":";
    if (m_lastElection)
    {
        const Election &e = *m_lastElection;
        out += "{\"atUs\":" + std::to_string(e.observedAtUs) + ",\"previousLeaderId\":" + num(e.previousLeaderId) +
            ",\"leaderId\":" + num(e.leaderId) + ",\"previousTerm\":" + num(e.previousTerm) + ",\"term\":" + num(e.term) +
            ",\"durationMs\":null,\"observedGapMs\":" + num(e.observedGapMs) + "}";
    }
    else
    {
        out += "null";
    }
    out += ",\"snapshot\":{\"position\":" + num(m_snapshot.position) + ",\"atUs\":" + num(m_snapshot.atUs) +
        ",\"agreement\":" + str(m_snapshot.agreement) + ",\"comparedPosition\":" + num(m_comparedPosition) +
        ",\"divergedNodes\":" + ids(m_diverged) + ",\"divergedReplicas\":" + ids(m_divergedReplicas) + "},\"maintenance\":" +
        (m_maintenance ? "{\"nodeId\":" + num(m_maintenance->nodeId) + ",\"sinceUs\":" +
                             std::to_string(m_maintenance->sinceUs) + "}"
                       : std::string("null")) +
        "}";
    return out;
}

BuildIdentity streamBuild()
{
    return BuildIdentity{ GW_VERSION, GW_SOURCE_SHA };
}

std::string engineFrame(const ClusterModel &core, const ClusterModel &me, const BuildIdentity &stream)
{
    auto text = [](const std::string &v) { return v.empty() ? std::optional<std::string>() : std::optional<std::string>(v); };
    const NodeView *coreLeader = core.leader();
    const NodeView *meLeader = me.leader();
    const std::optional<std::int64_t> consumed = nullptr != coreLeader ? coreLeader->feedCursor : std::nullopt;
    const std::optional<std::int64_t> head = nullptr != meLeader && meLeader->nextJournalSeq
        ? std::optional<std::int64_t>(*meLeader->nextJournalSeq - 1)
        : std::nullopt;
    const std::optional<std::int64_t> behind = consumed && head ? std::optional<std::int64_t>(*head - *consumed)
                                                                : std::nullopt;
    return "{\"type\":\"engine\",\"core\":" + core.json() + ",\"matchingEngine\":" + me.json() +
        ",\"bridge\":{\"consumedJournalSeq\":" + num(consumed) + ",\"meJournalSeq\":" + num(head) +
        ",\"entriesBehind\":" + num(behind) + "},\"stream\":{\"version\":" + str(text(stream.version)) +
        ",\"buildCommit\":" + str(text(stream.buildCommit)) + "}}";
}

std::string electionFrame(const char *clusterKey, const Election &e)
{
    std::string out = "{\"type\":\"election\",\"cluster\":" + api::quote(clusterKey) + ",\"phase\":" + api::quote(e.phase) +
        ",\"atUs\":" + std::to_string(e.observedAtUs) + ",\"previousTerm\":" + num(e.previousTerm) +
        ",\"previousLeaderId\":" + num(e.previousLeaderId);
    if ("start" == e.phase)
    {
        out += ",\"lastCommitPosition\":" + num(e.lastCommitPosition) + ",\"candidates\":" + ids(e.candidates);
    }
    else
    {
        out += ",\"term\":" + num(e.term) + ",\"leaderId\":" + num(e.leaderId) +
            ",\"firstEntryPosition\":null,\"durationMs\":null,\"observedGapMs\":" + num(e.observedGapMs) +
            ",\"orderEntryReopened\":null";
    }
    return out + "}";
}

std::optional<std::string> FrameGate::offer(std::string frame, std::int64_t nowMs)
{
    if (m_held && *m_held == frame)
    {
        return poll(nowMs);
    }
    if (!m_held && m_last && *m_last == frame)
    {
        m_unchanged++;
        return std::nullopt;
    }
    if (m_held && m_last && *m_last == frame)
    {
        m_held.reset(); // changed and changed back before it went out: nothing to send
        m_unchanged++;
        return std::nullopt;
    }
    m_held = std::move(frame);
    return poll(nowMs);
}

std::optional<std::int64_t> FrameGate::heldDueMs() const noexcept
{
    if (!m_held)
    {
        return std::nullopt;
    }
    return m_sentOnce ? m_lastSentMs + m_minIntervalMs : 0;
}

std::optional<std::string> FrameGate::poll(std::int64_t nowMs)
{
    if (!m_held)
    {
        return std::nullopt;
    }
#ifndef GW_NC_ENGINE_NO_RATE_CAP
    if (m_sentOnce && nowMs - m_lastSentMs < m_minIntervalMs)
    {
        return std::nullopt;
    }
#endif
    m_last = m_held;
    m_held.reset();
    m_lastSentMs = nowMs;
    m_sentOnce = true;
    return m_last;
}

}}}}
