#include "WsServer.h"

#include <pthread.h>

#include <algorithm>
#include <chrono>
#include <condition_variable>
#include <cstdio>
#include <deque>
#include <mutex>
#include <random>
#include <unordered_map>
#include <vector>

#include <boost/asio/dispatch.hpp>
#include <boost/asio/io_context.hpp>
#include <boost/asio/ip/tcp.hpp>
#include <boost/asio/post.hpp>
#include <boost/asio/steady_timer.hpp>
#include <boost/asio/strand.hpp>
#include <boost/beast/core.hpp>
#include <boost/beast/http.hpp>
#include <boost/beast/websocket.hpp>
#include <boost/json.hpp>

#include "gateway/common/Api.h"
#include "gateway/common/Json.h"
#include "gateway/common/RateLimit.h"

namespace openexchange { namespace gateway { namespace stream {

namespace beast = boost::beast;
namespace http = boost::beast::http;
namespace websocket = boost::beast::websocket;
namespace net = boost::asio;
namespace json = boost::json;
using tcp = net::ip::tcp;

namespace {

std::int64_t monoNs()
{
    return std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now().time_since_epoch())
        .count();
}

double epochSeconds()
{
    return std::chrono::duration<double>(std::chrono::system_clock::now().time_since_epoch()).count();
}

std::size_t closeSlot(std::uint16_t code)
{
    for (std::size_t i = 0; i < COUNTED_CLOSE_CODES.size(); ++i)
    {
        if (COUNTED_CLOSE_CODES[i] == code)
        {
            return i;
        }
    }
    return COUNTED_CLOSE_CODES.size();
}

std::string trim(std::string_view s)
{
    while (!s.empty() && (' ' == s.front() || '\t' == s.front()))
    {
        s.remove_prefix(1);
    }
    while (!s.empty() && (' ' == s.back() || '\t' == s.back()))
    {
        s.remove_suffix(1);
    }
    return std::string(s);
}

class WsConn;

// The waker: the duty thread pushes a connection here (lock-free) and notifies; this thread posts the write to the
// connection's strand. The ring holds one entry per connection at most (the outlet's kick flag), so it is sized by
// STREAM_MAX_CONNECTIONS and a push cannot fail while the bound holds.
class Waker
{
public:
    explicit Waker(std::size_t capacity) : m_ring(capacity) {}

    void start(const std::string &prefix)
    {
        m_thread = std::thread([this, prefix] {
            const std::string name = prefix + "-wake";
            pthread_setname_np(pthread_self(), name.c_str());
            run();
        });
    }
    bool stop(std::int64_t boundMs);
    bool push(std::weak_ptr<WsConn> conn)
    {
        if (!m_ring.tryPush(std::move(conn)))
        {
            return false;
        }
        m_signal.fetch_add(1, std::memory_order_release);
        m_signal.notify_one();
        return true;
    }

private:
    void run();
    MpmcRing<std::weak_ptr<WsConn>> m_ring;
    std::atomic<std::uint32_t> m_signal{ 0 };
    std::atomic<bool> m_stop{ false };
    std::atomic<bool> m_finished{ false };
    std::thread m_thread;
};

// The duty thread's view of one connection (StreamCore's Outlet) and the I/O side's handover.
class WsOutlet final : public Outlet
{
public:
    WsOutlet(std::size_t depth, Waker &waker) : m_handover(depth), m_waker(waker) {}

    // ---- duty side
    bool offer(const Text &frame) override
    {
        Text copy = frame;
        if (!m_handover.tryPush(std::move(copy)))
        {
            return false;
        }
        m_unwrittenMessages.fetch_add(1, std::memory_order_relaxed);
        m_unwrittenBytes.fetch_add(static_cast<std::int64_t>(frame->size()), std::memory_order_relaxed);
        kick();
        return true;
    }
    std::int64_t unwrittenMessages() const override { return m_unwrittenMessages.load(std::memory_order_relaxed); }
    std::int64_t unwrittenBytes() const override { return m_unwrittenBytes.load(std::memory_order_relaxed); }
    void close(std::uint16_t code, const char *) override
    {
        m_closeCode.store(code, std::memory_order_relaxed);
        m_closeRequested.store(true, std::memory_order_release);
        kick();
    }
    bool closed() const override { return m_gone.load(std::memory_order_acquire); }

    // ---- I/O side
    bool take(Text &frame) { return m_handover.tryPop(frame); }
    void written(std::size_t bytes)
    {
        m_unwrittenMessages.fetch_sub(1, std::memory_order_relaxed);
        m_unwrittenBytes.fetch_sub(static_cast<std::int64_t>(bytes), std::memory_order_relaxed);
    }
    bool ioPush(Text frame) // a frame of the I/O side's own (an error answer), behind what is queued
    {
        const std::size_t size = frame->size();
        if (!m_handover.tryPush(std::move(frame)))
        {
            return false;
        }
        m_unwrittenMessages.fetch_add(1, std::memory_order_relaxed);
        m_unwrittenBytes.fetch_add(static_cast<std::int64_t>(size), std::memory_order_relaxed);
        return true;
    }
    void clearKick() { m_kickPending.store(false, std::memory_order_release); }
    bool closeRequested() const { return m_closeRequested.load(std::memory_order_acquire); }
    std::uint16_t closeCode() const { return m_closeCode.load(std::memory_order_relaxed); }
    void markGone() { m_gone.store(true, std::memory_order_release); }

    std::weak_ptr<WsConn> conn;

private:
    void kick()
    {
        if (!m_kickPending.exchange(true, std::memory_order_acq_rel))
        {
            if (!m_waker.push(conn))
            {
                m_kickPending.store(false, std::memory_order_release); // cannot happen within the bound; retried next offer
            }
        }
    }

    MpmcRing<Text> m_handover;
    Waker &m_waker;
    std::atomic<std::int64_t> m_unwrittenMessages{ 0 };
    std::atomic<std::int64_t> m_unwrittenBytes{ 0 };
    std::atomic<bool> m_kickPending{ false };
    std::atomic<bool> m_closeRequested{ false };
    std::atomic<std::uint16_t> m_closeCode{ 0 };
    std::atomic<bool> m_gone{ false };
};

// The rechecks of demo tokens against the users store: one per token, whatever the number of its connections, and one
// answer serves all of them. A token with an open connection has one next check, 0.7 to 0.9 of demoRevalidateMs after
// its last confirmation (spread, so the tokens of one moment are not asked together, and early enough that a prompt
// answer is here before the interval ends).
//
// Bounds. At most `demoChecksInFlight` checks are with the store (its worker pool) at once, so a new sign-in finds room
// in that pool's queue and waits behind few checks. The rest wait here, first due first asked, each token at most once:
// never more entries than tokens with a connection. When the store is slower than the checks come due, every token is
// asked in turn and less often; a connection notices that only through the stale bound (WsConn::authorityCurrent).
//
// Every method may be called from any thread. An answer is taken on an I/O thread, never inside the store's.
class TokenChecks
{
public:
    struct Token
    {
        explicit Token(net::io_context &ioc) : timer(ioc) {}

        // monoNs of the last confirmation (when the store was asked); read by the connections without the lock
        std::atomic<std::int64_t> confirmedNs{ 0 };

        // under m_mutex
        enum class State
        {
            SCHEDULED, // the timer runs
            DUE,       // in m_due
            ASKED,     // with the store
        };
        State state = State::SCHEDULED;
        std::string key;
        Principal principal;
        std::unordered_map<std::uint64_t, std::weak_ptr<WsConn>> conns;
        net::steady_timer timer;
    };
    using TokenPtr = std::shared_ptr<Token>;

    TokenChecks(net::io_context &ioc, Authenticator &auth, const WsServerSettings &settings, WsCounters &counters) :
        m_ioc(ioc), m_auth(auth), m_settings(settings), m_counters(counters)
    {
    }

    // A connection signed in with this demo principal (its verifiedMs: the store's last confirmation, maybe a cached
    // one). It gets onRevoked() on its own executor when the store no longer knows the token.
    TokenPtr attach(const Principal &principal, std::uint64_t connId, std::weak_ptr<WsConn> conn);
    void detach(const TokenPtr &token, std::uint64_t connId);
    void clear(); // before the io_context goes

private:
    void confirmed(Token &t, std::int64_t verifiedMs);
    void schedule(const TokenPtr &t, std::int64_t inNs);
    void due(const TokenPtr &t);
    void ask();
    void answered(const TokenPtr &t, const AuthResult &result);
    std::int64_t spreadNs(double from, double to);

    net::io_context &m_ioc;
    Authenticator &m_auth;
    const WsServerSettings &m_settings;
    WsCounters &m_counters;
    std::mutex m_mutex;
    std::unordered_map<std::string, TokenPtr> m_tokens;
    std::deque<TokenPtr> m_due;
    std::int64_t m_asked = 0;
    std::minstd_rand m_random{ std::random_device{}() };
};

}

struct WsServer::Impl
{
    Impl(WsServerSettings s, Authenticator &a, CommandRing &c) :
        settings(std::move(s)), auth(a), commands(c), sources(settings.trustedProxies),
        lookupBuckets(settings.tokenLookupRate, settings.tokenLookupBurst),
        resumeBuckets(Rate{ settings.userResumesPerSecond, 1000, "" },
            std::max(settings.userResumeBurst, 4 * settings.userMaxConnections)),
        checks(ioc, auth, settings, counters),
        acceptor(net::make_strand(ioc)),
        waker(static_cast<std::size_t>(settings.maxConnections) + 16)
    {
    }

    ~Impl() { checks.clear(); }

    void accept();

    enum class SourceAdmission
    {
        ACCEPTED,
        CONNECTION_LIMIT,
        PENDING_LIMIT,
    };
    struct SourceQuota
    {
        std::int64_t connections = 0;
        std::int64_t pending = 0;
    };

    // One of the STREAM_MAX_PENDING_HEADERS slots of sockets that have not delivered their request head.
    bool reserveHead()
    {
        std::int64_t held = counters.pendingHeaders.load(std::memory_order_relaxed);
        while (held < settings.maxPendingHeaders)
        {
            if (counters.pendingHeaders.compare_exchange_weak(held, held + 1, std::memory_order_acq_rel,
                    std::memory_order_relaxed))
            {
                return true;
            }
        }
        return false;
    }

    void releaseHead() { counters.pendingHeaders.fetch_sub(1, std::memory_order_acq_rel); }

    SourceAdmission reserveSource(const std::string &source)
    {
        std::lock_guard<std::mutex> lock(quotaMutex);
        SourceQuota &q = sourceQuotas[source];
        if (q.connections >= settings.sourceMaxConnections)
        {
            return SourceAdmission::CONNECTION_LIMIT;
        }
        if (q.pending >= settings.sourceMaxPendingConnections)
        {
            return SourceAdmission::PENDING_LIMIT;
        }
        q.connections++;
        q.pending++;
        return SourceAdmission::ACCEPTED;
    }

    void establishSource(const std::string &source)
    {
        std::lock_guard<std::mutex> lock(quotaMutex);
        const auto it = sourceQuotas.find(source);
        if (it != sourceQuotas.end() && it->second.pending > 0)
        {
            it->second.pending--;
        }
    }

    void releaseSource(const std::string &source, bool pending)
    {
        std::lock_guard<std::mutex> lock(quotaMutex);
        const auto it = sourceQuotas.find(source);
        if (it == sourceQuotas.end())
        {
            return;
        }
        if (pending && it->second.pending > 0)
        {
            it->second.pending--;
        }
        if (it->second.connections > 0)
        {
            it->second.connections--;
        }
        if (0 == it->second.connections)
        {
            sourceQuotas.erase(it);
        }
    }

    bool reserveUser(std::int64_t userId)
    {
        std::lock_guard<std::mutex> lock(quotaMutex);
        std::int64_t &held = userConnections[userId];
        if (held >= settings.userMaxConnections)
        {
            return false;
        }
        held++;
        return true;
    }

    void releaseUser(std::int64_t userId)
    {
        std::lock_guard<std::mutex> lock(quotaMutex);
        const auto it = userConnections.find(userId);
        if (it == userConnections.end())
        {
            return;
        }
        if (--it->second <= 0)
        {
            userConnections.erase(it);
        }
    }

    WsServerSettings settings;
    WsServer::EdgeAnswer edge; // GET /ready/edge, set before start
    Authenticator &auth;
    CommandRing &commands;
    SourceAddress sources;
    KeyedRateLimiter lookupBuckets;
    KeyedRateLimiter resumeBuckets; // by userId
    // used by a connection's destructor, so declared before the io_context, which destroys the last connections
    WsCounters counters;
    std::mutex quotaMutex;
    std::unordered_map<std::string, SourceQuota> sourceQuotas;
    std::unordered_map<std::int64_t, std::int64_t> userConnections;
    TokenChecks checks;
    net::io_context ioc;
    tcp::acceptor acceptor;
    Waker waker;
    std::atomic<std::uint64_t> nextConnId{ 1 };
    std::uint16_t port = 0;
    std::vector<std::thread> threads;
    std::mutex mutex;
    std::condition_variable cv;
    int running = 0;
};

namespace {

bool Waker::stop(std::int64_t boundMs)
{
    if (!m_thread.joinable())
    {
        return true;
    }
    m_stop.store(true, std::memory_order_release);
    m_signal.fetch_add(1, std::memory_order_release);
    m_signal.notify_all();
    const std::int64_t end = monoNs() + boundMs * 1'000'000LL;
    while (!m_finished.load(std::memory_order_acquire) && monoNs() < end)
    {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    if (!m_finished.load(std::memory_order_acquire))
    {
        m_thread.detach();
        return false;
    }
    m_thread.join();
    return true;
}

class WsConn : public std::enable_shared_from_this<WsConn>
{
public:
    // `peer` holds one STREAM_MAX_PENDING_HEADERS slot (Impl::reserveHead), released when its request head arrives
    WsConn(tcp::socket socket, WsServer::Impl &impl, net::ip::address peer) :
        m_ws(std::move(socket)), m_impl(impl), m_timer(m_ws.get_executor()), m_id(impl.nextConnId.fetch_add(1)),
        m_userOps(impl.settings.userOpsPerSecond, 1000, impl.settings.userOpsBurst),
        m_peer(std::move(peer))
    {
    }

    ~WsConn()
    {
        detachToken();
        if (m_userReserved)
        {
            m_impl.releaseUser(m_userId);
        }
        releaseHead();
        if (m_sourceReserved)
        {
            m_impl.releaseSource(m_source, m_sourcePending);
        }
        m_impl.counters.connections.fetch_sub(1, std::memory_order_relaxed);
        if (m_anonymous)
        {
            m_impl.counters.anonConnections.fetch_sub(1, std::memory_order_relaxed);
        }
    }

    void start()
    {
        net::dispatch(m_ws.get_executor(), [self = shared_from_this()] { self->readRequest(); });
    }

    // The store knows the demo token no more, or as another user's: closed now.
    void onRevoked()
    {
        m_revoked = true;
        if (!m_upgraded || m_finished || m_closing || m_closeAfterWrite)
        {
            return;
        }
        m_impl.counters.authFailed.fetch_add(1, std::memory_order_relaxed);
        closeWith(1008, "AUTH_REVOKED");
    }

    void onKick()
    {
        if (!m_outlet)
        {
            return;
        }
        m_outlet->clearKick();
        if (m_outlet->closeRequested() && !m_closing)
        {
            m_closeAfterWrite = true;
            m_pendingCloseCode = m_outlet->closeCode();
            m_pendingCloseReason = "RESYNC";
            m_closeRequestedNs = monoNs();
            // what the duty thread queued after the bound is not sent: it goes now, not when a blocked write ends
            Text unsent;
            while (m_outlet->take(unsent))
            {
                m_outlet->written(unsent->size());
            }
        }
        if (!m_writing)
        {
            writeNext();
        }
    }

    net::any_io_executor executor() { return m_ws.get_executor(); }

private:
    // ---------------------------------------------------------------- the upgrade and the header credential

    void readRequest()
    {
        m_parser.emplace();
        m_parser->header_limit(static_cast<std::uint32_t>(m_impl.settings.maxHeaderBytes));
        m_parser->body_limit(0);
        beast::get_lowest_layer(m_ws).expires_after(std::chrono::milliseconds(m_impl.settings.authTimeoutMs));
        http::async_read(beast::get_lowest_layer(m_ws), m_buffer, *m_parser,
            [self = shared_from_this()](beast::error_code ec, std::size_t) { self->onRequest(ec); });
    }

    void releaseHead()
    {
        if (m_headPending)
        {
            m_headPending = false;
            m_impl.releaseHead();
        }
    }

    void onRequest(beast::error_code ec)
    {
        releaseHead();
        if (ec)
        {
            finish();
            return;
        }
        m_request = m_parser->release();
        if (!admitSource())
        {
            return;
        }
        const std::string_view target(m_request.target().data(), m_request.target().size());
        const std::size_t q = target.find('?');
        const std::string_view path = target.substr(0, q);
        if ("/ready/edge" == path && m_impl.edge)
        {
            const std::string_view method(m_request.method_string().data(), m_request.method_string().size());
            auto [status, body] = m_impl.edge(method, target);
            httpPlain(status, std::move(body));
            return;
        }
        if (api::USER_STREAM_PATH != path)
        {
            httpError(404, api::code::NOT_FOUND, "not found", "the user stream is at " + std::string(api::USER_STREAM_PATH));
            return;
        }
        if (std::string_view::npos != q)
        {
            httpError(400, api::code::VALIDATION, "query parameters are not accepted",
                "a credential never travels in a URL: use the bearer subprotocol, a header or the first frame");
            return;
        }
        if (!websocket::is_upgrade(m_request))
        {
            httpError(426, api::code::VALIDATION, "a WebSocket upgrade is required", std::nullopt);
            return;
        }
        // the credential paths: subprotocol, header, or none (the first frame)
        int given = 0;
        if (auto it = m_request.find(http::field::sec_websocket_protocol); it != m_request.end())
        {
            std::vector<std::string> protocols;
            std::string_view v(it->value().data(), it->value().size());
            while (!v.empty())
            {
                const std::size_t comma = v.find(',');
                protocols.push_back(trim(v.substr(0, comma)));
                v = std::string_view::npos == comma ? std::string_view() : v.substr(comma + 1);
            }
            if (protocols.size() != 2 || "bearer" != protocols[0] || protocols[1].empty())
            {
                httpError(401, api::code::UNAUTHORIZED, "unauthorized",
                    "the only subprotocol is \"bearer, <token>\"");
                return;
            }
            m_subprotocol = true;
            m_authorization = "Bearer " + protocols[1];
            given++;
        }
        if (auto it = m_request.find(http::field::authorization); it != m_request.end())
        {
            m_authorization = std::string(it->value().data(), it->value().size());
            given++;
        }
        if (auto it = m_request.find("X-API-Key"); it != m_request.end())
        {
            m_apiKey = std::string(it->value().data(), it->value().size());
            given++;
        }
        if (m_request.count(http::field::authorization) > 1 || m_request.count("X-API-Key") > 1)
        {
            given = 2;
        }
        if (given > 1)
        {
            httpError(401, api::code::UNAUTHORIZED, "unauthorized", "one credential per connection");
            return;
        }
        if (0 == given)
        {
            acceptUpgrade(); // the credential comes in the first frame
            return;
        }
        resolve([self = shared_from_this()](AuthResult result) {
            net::post(self->m_ws.get_executor(), [self, result = std::move(result)] {
                if (AuthOutcome::OK != result.outcome)
                {
                    self->m_impl.counters.authFailed.fetch_add(1, std::memory_order_relaxed);
                    switch (result.outcome)
                    {
                        case AuthOutcome::RATE_LIMITED:
                            self->httpError(429, api::code::RATE_LIMITED, "too many requests", result.detail);
                            return;
                        case AuthOutcome::UNAVAILABLE:
                            self->httpError(503, api::code::AUTH_UNAVAILABLE, "the users store is unavailable", result.detail);
                            return;
                        case AuthOutcome::BUSY:
                            self->httpError(503, api::code::AUTH_BUSY, "the users store is busy", result.detail);
                            return;
                        default:
                            self->httpError(401, api::code::UNAUTHORIZED, "unauthorized", result.detail);
                            return;
                    }
                }
                if (!self->admitPrincipal(std::move(result.principal)))
                {
                    self->httpError(429, api::code::RATE_LIMITED, "too many connections",
                        "this user has reached STREAM_USER_MAX_CONNECTIONS");
                    return;
                }
                self->acceptUpgrade();
            });
        });
    }

    // The client source of the request (the peer, or behind a trusted proxy the client-IP header) takes one of its
    // STREAM_SOURCE_MAX_CONNECTIONS, pending until the connection authenticates or opens anonymously; refused: 429.
    bool admitSource()
    {
        std::vector<std::string_view> forwarded;
        if (m_impl.sources.enabled())
        {
            for (auto range = m_request.equal_range(m_impl.settings.clientIpHeader); range.first != range.second;
                 ++range.first)
            {
                forwarded.emplace_back(range.first->value().data(), range.first->value().size());
            }
        }
        m_source = budgetKey(m_impl.sources.resolve(m_peer, forwarded), m_impl.settings.sourceV6PrefixBits);
        switch (m_impl.reserveSource(m_source))
        {
            case WsServer::Impl::SourceAdmission::ACCEPTED:
                m_sourceReserved = true;
                m_sourcePending = true;
                return true;
            case WsServer::Impl::SourceAdmission::PENDING_LIMIT:
                m_impl.counters.sourceRefusedPending.fetch_add(1, std::memory_order_relaxed);
                httpError(429, api::code::RATE_LIMITED, "too many connections",
                    "this client source has reached STREAM_SOURCE_MAX_PENDING connections that have not authenticated");
                return false;
            case WsServer::Impl::SourceAdmission::CONNECTION_LIMIT:
                break;
        }
        m_impl.counters.sourceRefusedConnections.fetch_add(1, std::memory_order_relaxed);
        httpError(429, api::code::RATE_LIMITED, "too many connections",
            "this client source has reached STREAM_SOURCE_MAX_CONNECTIONS");
        return false;
    }

    void resolve(Authenticator::Done done)
    {
        CredentialHeaders h;
        if (!m_authorization.empty())
        {
            h.authorization = std::string_view(m_authorization);
        }
        if (!m_apiKey.empty())
        {
            h.apiKey = std::string_view(m_apiKey);
        }
        h.lookupBudget = [this] {
            return m_impl.lookupBuckets.take(m_source, m_impl.auth.nowMs());
        };
        m_impl.auth.resolve(h, std::move(done));
    }

    // An HTTP answer that is no refusal (GET /ready/edge): status and JSON body, then the connection closes.
    void httpPlain(unsigned status, std::string body)
    {
        auto response = std::make_shared<http::response<http::string_body>>(static_cast<http::status>(status), 11);
        response->set(http::field::content_type, "application/json");
        response->set(http::field::cache_control, "no-store");
        response->body() = std::move(body);
        response->keep_alive(false);
        response->prepare_payload();
        beast::get_lowest_layer(m_ws).expires_after(std::chrono::milliseconds(m_impl.settings.authTimeoutMs));
        http::async_write(beast::get_lowest_layer(m_ws), *response,
            [self = shared_from_this(), response](beast::error_code, std::size_t) {
                beast::error_code ignored;
                beast::get_lowest_layer(self->m_ws).socket().shutdown(tcp::socket::shutdown_send, ignored);
                self->finish();
            });
    }

    void httpError(unsigned status, const char *code, std::string text, std::optional<std::string> detail)
    {
        m_impl.counters.httpRefused.fetch_add(1, std::memory_order_relaxed);
        ApiResponse r = api::error(status, code, std::move(text), std::move(detail));
        auto response = std::make_shared<http::response<http::string_body>>(static_cast<http::status>(status), 11);
        response->set(http::field::content_type, "application/json");
        response->set(http::field::cache_control, "no-store");
        for (const auto &[name, value] : r.headers)
        {
            response->insert(beast::string_view(name.data(), name.size()), beast::string_view(value.data(), value.size()));
        }
        response->body() = std::move(r.body);
        response->keep_alive(false);
        response->prepare_payload();
        beast::get_lowest_layer(m_ws).expires_after(std::chrono::milliseconds(m_impl.settings.authTimeoutMs));
        http::async_write(beast::get_lowest_layer(m_ws), *response,
            [self = shared_from_this(), response](beast::error_code, std::size_t) {
                beast::error_code ignored;
                beast::get_lowest_layer(self->m_ws).socket().shutdown(tcp::socket::shutdown_send, ignored);
                self->finish();
            });
    }

    void acceptUpgrade()
    {
        beast::get_lowest_layer(m_ws).expires_never();
        websocket::stream_base::timeout t{};
        t.handshake_timeout = std::chrono::milliseconds(m_impl.settings.authTimeoutMs);
        t.idle_timeout = websocket::stream_base::none(); // this connection's own ping and idle rules (timer)
        t.keep_alive_pings = false;
        m_ws.set_option(t);
        m_ws.read_message_max(static_cast<std::size_t>(m_impl.settings.maxMessageBytes));
        const bool sub = m_subprotocol;
        m_ws.set_option(websocket::stream_base::decorator([sub](websocket::response_type &res) {
            if (sub)
            {
                res.set(http::field::sec_websocket_protocol, "bearer");
            }
            res.set(http::field::cache_control, "no-store");
        }));
        m_ws.control_callback([this](websocket::frame_type, beast::string_view) { m_lastActivityNs = monoNs(); });
        m_ws.async_accept(m_request, [self = shared_from_this()](beast::error_code ec) { self->onAccepted(ec); });
    }

    void onAccepted(beast::error_code ec)
    {
        if (ec)
        {
            finish();
            return;
        }
        m_ws.text(true);
        m_ws.auto_fragment(false); // one message, one frame (a snapshot is written whole)
        m_upgraded = true;
        m_lastActivityNs = monoNs();
        m_outlet = std::make_shared<WsOutlet>(m_impl.settings.handoverDepth, m_impl.waker);
        m_outlet->conn = weak_from_this();
        if (m_revoked)
        {
            onRevoked(); // while the upgrade was on its way
            armTimer();
            return;
        }
        if (m_userId > 0)
        {
            open();
        }
        else
        {
            m_authDeadlineNs = monoNs() + m_impl.settings.authTimeoutMs * 1'000'000LL;
        }
        armTimer();
        read();
    }

    // ---------------------------------------------------------------- after the upgrade

    bool admitPrincipal(Principal principal)
    {
        if (!m_impl.reserveUser(principal.userId))
        {
            m_impl.counters.userRefusedCapacity.fetch_add(1, std::memory_order_relaxed);
            return false;
        }
        m_userId = principal.userId;
        m_principal = std::move(principal);
        if (PrincipalMode::DEMO == m_principal->mode)
        {
            m_token = m_impl.checks.attach(*m_principal, m_id, weak_from_this());
        }
        m_userReserved = true;
        establishSource();
        return true;
    }

    void establishSource()
    {
        if (m_sourceReserved && m_sourcePending)
        {
            m_impl.establishSource(m_source);
            m_sourcePending = false;
        }
    }

    void open()
    {
        StreamCommand c;
        c.kind = StreamCommand::Kind::OPEN;
        c.connId = m_id;
        c.userId = m_userId;
        c.anonymous = m_anonymous;
        c.outlet = m_outlet;
        if (!m_impl.commands.tryPush(std::move(c)))
        {
            m_impl.counters.opsRefused.fetch_add(1, std::memory_order_relaxed);
            closeWith(1013, "OVERLOADED");
            return;
        }
        m_opened = true;
    }

    void read()
    {
        m_ws.async_read(m_readBuffer, [self = shared_from_this()](beast::error_code ec, std::size_t) { self->onRead(ec); });
    }

    void onRead(beast::error_code ec)
    {
        if (ec)
        {
            if (ec == websocket::error::message_too_big)
            {
                countClose(1009);
            }
            else if (ec == websocket::error::closed)
            {
                countClose(m_ws.reason().code);
            }
            else if (!m_closing)
            {
                countClose(1006);
            }
            finish();
            return;
        }
        m_lastActivityNs = monoNs();
        const std::string frame = beast::buffers_to_string(m_readBuffer.data());
        m_readBuffer.consume(m_readBuffer.size());
        if (!m_ws.got_text())
        {
            closeWith(1003, "text frames only");
            return;
        }
        onFrame(frame);
        if (!m_closing)
        {
            read();
        }
    }

    void onFrame(const std::string &text)
    {
        const JsonParse parsed = parseJson(text);
        if (JsonParse::Outcome::DUPLICATE_KEY == parsed.outcome)
        {
            sendError(api::code::VALIDATION, "field " + parsed.detail + " is given twice");
            return;
        }
        const json::value &v = parsed.value;
        if (!parsed.ok() || !v.is_object())
        {
            sendError(api::code::VALIDATION, "a client frame is one JSON object");
            return;
        }
        std::string where;
        if (api::namesAUser(v, where))
        {
#ifdef GW_NC_ROUTE_BY_FRAME_USER
            // test-only control: the frame's user is passed on to the router instead of closing
            m_frameUserId = 0;
            if (const auto *o = v.if_object(); nullptr != o)
            {
                if (const json::value *u = o->if_contains("userId"); nullptr != u && u->is_int64())
                {
                    m_frameUserId = u->as_int64();
                }
            }
            if (0 == m_frameUserId)
#endif
            {
                closeWith(4003, "a client frame names a user");
                return;
            }
        }
        const json::object &o = v.as_object();
        const json::value *op = o.if_contains("op");
        if (nullptr == op || !op->is_string())
        {
            sendError(api::code::VALIDATION, "a client frame names its op");
            return;
        }
        const std::string_view name(op->as_string().data(), op->as_string().size());
        if (!m_opened && 0 == m_userId && !m_anonymous)
        {
            firstFrame(o, name);
            return;
        }
        if (!m_opened)
        {
            return; // the open was refused; the close is under way
        }
        if (m_anonymous && "auth" == name)
        {
            refuseAnonymous("a signed-out connection cannot sign in; open a new connection with a credential");
            return;
        }
        if ("ping" == name)
        {
            if (!onlyKeys(o, { "op" }))
            {
                return;
            }
            if (m_anonymous)
            {
                // answered here: an anonymous connection follows no event stream (its pong never has an eventSeq), and
                // its pings never reach the command ring the signed-in connections share
                ioFrame(std::make_shared<const std::string>("{\"type\":\"pong\",\"eventSeq\":null}"));
                return;
            }
            if (!takeOp())
            {
                return;
            }
            StreamCommand c;
            c.kind = StreamCommand::Kind::PING;
            c.connId = m_id;
            pushOp(std::move(c));
            return;
        }
        if ("subscribe" == name || "unsubscribe" == name)
        {
            const bool sub = "subscribe" == name;
#ifdef GW_NC_ROUTE_BY_FRAME_USER
            // test-only control: the frame's userId reached here (a published build closed it 4003 above)
            if (!onlyKeys(o, sub ? std::initializer_list<std::string_view>{ "op", "channels", "resume", "userId" }
                                 : std::initializer_list<std::string_view>{ "op", "channels", "userId" }))
#else
            if (!onlyKeys(o, sub ? std::initializer_list<std::string_view>{ "op", "channels", "resume" }
                                 : std::initializer_list<std::string_view>{ "op", "channels" }))
#endif
            {
                return;
            }
            const json::value *ch = o.if_contains("channels");
            unsigned channels = 0;
            if (nullptr == ch || !ch->is_array() || ch->as_array().empty())
            {
                sendError(api::code::VALIDATION, "channels is a non-empty list of orders, fills, balances, engine");
                return;
            }
            for (const json::value &c : ch->as_array())
            {
                const unsigned bit = channelBit(c);
                if (0 == bit)
                {
                    sendError(api::code::VALIDATION, "unknown channel (orders, fills, balances, engine)");
                    return;
                }
                channels |= bit;
            }
            if (m_anonymous && sub && (0 != (channels & ~channel::ENGINE) || nullptr != o.if_contains("resume")))
            {
                refuseAnonymous("a signed-out connection receives the engine channel only (no orders, fills, balances "
                    "or resume)");
                return;
            }
            if (m_anonymous && !m_anonOps->take(monoNs() / 1'000'000).ok)
            {
                // the ops an anonymous connection may put on the shared command ring
                m_impl.counters.anonRefusedOps.fetch_add(1, std::memory_order_relaxed);
                sendError(api::code::RATE_LIMITED, "too many subscribe and unsubscribe ops on a signed-out connection");
                return;
            }
            if (!m_anonymous && !takeOp())
            {
                return;
            }
            StreamCommand c;
            c.kind = sub ? StreamCommand::Kind::SUBSCRIBE : StreamCommand::Kind::UNSUBSCRIBE;
            c.connId = m_id;
            c.channels = channels;
            c.frameUserId = m_frameUserId;
            if (const json::value *r = o.if_contains("resume"); sub && nullptr != r)
            {
                const json::object *ro = r->if_object();
                const json::value *seq = nullptr == ro ? nullptr : ro->if_contains("eventSeq");
                if (nullptr == ro || ro->size() != 1 || nullptr == seq || !(seq->is_int64() || seq->is_uint64()) ||
                    (seq->is_int64() && seq->as_int64() < 0) ||
                    (seq->is_uint64() && seq->as_uint64() > static_cast<std::uint64_t>(INT64_MAX)))
                {
                    sendError(api::code::VALIDATION, "resume is {\"eventSeq\": a non-negative integer}");
                    return;
                }
                if (!m_impl.resumeBuckets.take(std::to_string(m_userId), monoNs() / 1'000'000).ok)
                {
                    m_impl.counters.userResumesLimited.fetch_add(1, std::memory_order_relaxed);
                    closeWith(1013, "RATE_LIMITED");
                    return;
                }
                c.hasResume = true;
                c.resumeFrom = seq->is_int64() ? seq->as_int64() : static_cast<std::int64_t>(seq->as_uint64());
            }
            pushOp(std::move(c));
            return;
        }
        if ("auth" == name)
        {
            sendError(api::code::VALIDATION, "this connection is already authenticated");
            return;
        }
        sendError(api::code::VALIDATION, "unknown op (subscribe, unsubscribe, ping)");
    }

    bool onlyKeys(const json::object &o, std::initializer_list<std::string_view> allowed)
    {
        for (const auto &kv : o)
        {
            bool ok = false;
            for (const std::string_view a : allowed)
            {
                ok = ok || a == std::string_view(kv.key().data(), kv.key().size());
            }
            if (!ok)
            {
                sendError(api::code::VALIDATION, "unknown field " + std::string(kv.key()));
                return false;
            }
        }
        return true;
    }

    static unsigned channelBit(const json::value &v)
    {
        const json::string *s = v.if_string();
        return nullptr == s ? 0u : "orders" == *s ? channel::ORDERS : "fills" == *s ? channel::FILLS
            : "balances" == *s ? channel::BALANCES : "engine" == *s ? channel::ENGINE : 0u;
    }

    // {"op":"subscribe","channels":["engine"]}: the engine channel alone (named once or more), no other key
    static bool anonymousEngineSubscribe(const json::object &o, std::string_view name)
    {
        const json::value *ch = o.if_contains("channels");
        if ("subscribe" != name || o.size() != 2 || nullptr == ch || !ch->is_array() || ch->as_array().empty())
        {
            return false;
        }
        for (const json::value &c : ch->as_array())
        {
            if (channel::ENGINE != channelBit(c))
            {
                return false;
            }
        }
        return true;
    }

    // A connection with no user: the engine status only, inside its own share of the connections.
    void openAnonymous()
    {
        const std::int64_t held = m_impl.counters.anonConnections.fetch_add(1, std::memory_order_relaxed) + 1;
        if (held > m_impl.settings.anonMaxConnections)
        {
            m_impl.counters.anonConnections.fetch_sub(1, std::memory_order_relaxed);
            m_impl.counters.anonRefusedCapacity.fetch_add(1, std::memory_order_relaxed);
            closeWith(1013, "ANON_CAPACITY");
            return;
        }
        m_anonymous = true; // counted until the connection is destroyed
        establishSource();
        m_authDeadlineNs = -1;
        m_anonOps.emplace(m_impl.settings.anonOpsPerSecond, 1000, m_impl.settings.anonOpsBurst);
        open();
    }

    void refuseAnonymous(const std::string &text)
    {
        m_impl.counters.anonRefusedOps.fetch_add(1, std::memory_order_relaxed);
        sendError(api::code::VALIDATION, text);
    }

    void firstFrame(const json::object &o, std::string_view name)
    {
        if (m_authPending)
        {
            return; // one credential: frames before its answer are dropped
        }
        if (anonymousEngineSubscribe(o, name))
        {
            openAnonymous();
            return;
        }
        const json::value *token = o.if_contains("token");
        if ("auth" != name || o.size() != 2 || nullptr == token || !token->is_string() || token->as_string().empty())
        {
            m_impl.counters.authFailed.fetch_add(1, std::memory_order_relaxed);
            closeWith(1008, "the first frame is {\"op\":\"auth\",\"token\":\"...\"}");
            return;
        }
        m_authPending = true;
        m_authorization = "Bearer " + std::string(token->as_string().data(), token->as_string().size());
        resolve([self = shared_from_this()](AuthResult result) {
            net::post(self->m_ws.get_executor(), [self, result = std::move(result)] {
                self->m_authPending = false;
                if (self->m_closing)
                {
                    return;
                }
                if (AuthOutcome::OK != result.outcome)
                {
                    self->m_impl.counters.authFailed.fetch_add(1, std::memory_order_relaxed);
                    const bool later = AuthOutcome::UNAVAILABLE == result.outcome || AuthOutcome::BUSY == result.outcome;
                    self->closeWith(later ? 1013 : 1008, later ? "AUTH_UNAVAILABLE" : "UNAUTHORIZED");
                    return;
                }
                if (!self->admitPrincipal(std::move(result.principal)))
                {
                    self->closeWith(1013, "USER_CAPACITY");
                    return;
                }
                self->m_authDeadlineNs = -1;
                self->open();
            });
        });
    }

    // One op of a signed-in connection, before it reaches the command ring; refused: an error frame, counted.
    bool takeOp()
    {
        if (m_userOps.take(monoNs() / 1'000'000).ok)
        {
            return true;
        }
        m_impl.counters.userOpsLimited.fetch_add(1, std::memory_order_relaxed);
        sendError(api::code::RATE_LIMITED, "too many ops on this connection");
        return false;
    }

    void pushOp(StreamCommand c)
    {
        if (!m_impl.commands.tryPush(std::move(c)))
        {
            m_impl.counters.opsRefused.fetch_add(1, std::memory_order_relaxed);
            sendError(api::code::OVERLOADED, "the stream is overloaded; send the op again");
        }
    }

    void sendError(const char *code, const std::string &text)
    {
        if (!m_outlet || m_closing)
        {
            return;
        }
        ioFrame(std::make_shared<const std::string>("{\"type\":\"error\",\"code\":\"" + std::string(code) +
            "\",\"error\":" + api::quote(text) + "}"));
    }

    // a frame of the I/O side's own, behind what is queued (dropped when the handover is full: the duty side's bound,
    // which counts it as unwritten, closes such a connection 4001)
    void ioFrame(Text frame)
    {
        if (!m_outlet || m_closing)
        {
            return;
        }
        if (m_outlet->ioPush(std::move(frame)) && !m_writing)
        {
            writeNext();
        }
    }

    // ---------------------------------------------------------------- writes, in handover order

    void detachToken()
    {
        if (m_token)
        {
            m_impl.checks.detach(m_token, m_id);
            m_token.reset();
        }
    }

    bool authorityCurrent(std::int64_t nowNs)
    {
        if (!m_principal)
        {
            return true;
        }
        if (PrincipalMode::JWT == m_principal->mode)
        {
            if (!m_principal->expiresAtSeconds || epochSeconds() >= *m_principal->expiresAtSeconds)
            {
                closeWith(1008, "AUTH_EXPIRED");
                return false;
            }
        }
        else if (m_token)
        {
#ifndef GW_NC_NO_STALE_BOUND
            if (nowNs - m_token->confirmedNs.load(std::memory_order_acquire) > m_impl.settings.tokenStaleMs * 1'000'000LL)
            {
                // as REST: a token the store has not confirmed for GATEWAY_TOKEN_STALE_MS is not served
                m_impl.counters.authFailed.fetch_add(1, std::memory_order_relaxed);
                closeWith(1013, "AUTH_UNAVAILABLE");
                return false;
            }
#else
            (void)nowNs;
#endif
        }
        return true;
    }

    void writeNext()
    {
        if (m_closing)
        {
            return;
        }
        m_writing = false;
        if (!m_closeAfterWrite && !authorityCurrent(monoNs()))
        {
            return;
        }
        Text frame;
        if (!m_outlet->take(frame))
        {
            m_writing = false;
            if (m_closeAfterWrite && !m_pinging)
            {
                m_closeAfterWrite = false;
                closeWith(m_pendingCloseCode, m_pendingCloseReason.c_str());
            }
            return;
        }
        if (m_closeAfterWrite)
        {
            // the duty thread asked for the close: what it queued after the bound is not sent
            m_outlet->written(frame->size());
            writeNext();
            return;
        }
        m_writing = true;
        m_ws.async_write(net::buffer(*frame), [self = shared_from_this(), frame](beast::error_code ec, std::size_t) {
            self->m_outlet->written(frame->size());
            if (ec)
            {
                self->m_writing = false;
                if (!self->m_closing)
                {
                    self->countClose(1006);
                }
                self->hardClose();
                return;
            }
            self->m_impl.counters.framesSent.fetch_add(1, std::memory_order_relaxed);
            self->writeNext();
        });
    }

    // ---------------------------------------------------------------- liveness and closing

    void armTimer()
    {
        // Wake exactly at an authority deadline when it is nearer than the ordinary liveness step.
        const std::int64_t stepMs = std::max<std::int64_t>(1, std::min({ m_impl.settings.pingMs,
            m_impl.settings.authTimeoutMs, m_impl.settings.idleMs, std::int64_t{ 2000 } }) / 2);
        net::steady_timer::duration delay = std::chrono::duration_cast<net::steady_timer::duration>(
            std::chrono::milliseconds(stepMs));
        if (!m_closing && !m_closeAfterWrite && m_principal)
        {
            if (PrincipalMode::JWT == m_principal->mode && m_principal->expiresAtSeconds)
            {
                const double left = *m_principal->expiresAtSeconds - epochSeconds();
                if (left <= 0.0)
                {
                    delay = net::steady_timer::duration::zero();
                }
                else if (left * 1000.0 < static_cast<double>(stepMs))
                {
                    delay = std::chrono::duration_cast<net::steady_timer::duration>(std::chrono::duration<double>(left));
                }
            }
            else if (m_token)
            {
                // the stale bound: one nanosecond past it, where authorityCurrent closes
                const std::int64_t left = m_token->confirmedNs.load(std::memory_order_acquire) +
                    m_impl.settings.tokenStaleMs * 1'000'000LL + 1 - monoNs();
                if (left <= 0)
                {
                    delay = net::steady_timer::duration::zero();
                }
                else if (left < stepMs * 1'000'000LL)
                {
                    delay = std::chrono::duration_cast<net::steady_timer::duration>(std::chrono::nanoseconds(left));
                }
            }
        }
        m_timer.expires_after(delay);
        m_timer.async_wait([self = shared_from_this()](beast::error_code ec) {
            if (!ec)
            {
                self->onTimer();
            }
        });
    }

    void onTimer()
    {
        if (m_finished)
        {
            return;
        }
        const std::int64_t now = monoNs();
        if (m_closing || m_closeAfterWrite)
        {
            const std::int64_t since = m_closing ? m_closingNs : m_closeRequestedNs;
            if (now - since > m_impl.settings.idleMs * 1'000'000LL)
            {
                hardClose(); // the peer does not let the close (or the write before it) finish
                return;
            }
            armTimer();
            return;
        }
        if (m_authDeadlineNs >= 0 && !m_opened && now > m_authDeadlineNs)
        {
            m_impl.counters.authFailed.fetch_add(1, std::memory_order_relaxed);
            closeWith(1008, "AUTH_TIMEOUT");
            armTimer();
            return;
        }
        if (!authorityCurrent(now))
        {
            armTimer();
            return;
        }
        if (now - m_lastActivityNs > m_impl.settings.idleMs * 1'000'000LL)
        {
            closeWith(1001, "idle");
            armTimer();
            return;
        }
        if (now - m_lastPingNs >= m_impl.settings.pingMs * 1'000'000LL && !m_writing && !m_pinging)
        {
            m_lastPingNs = now;
            m_pinging = true;
            m_ws.async_ping({}, [self = shared_from_this()](beast::error_code) {
                self->m_pinging = false;
                if (self->m_closeAfterWrite && !self->m_writing)
                {
                    self->writeNext(); // a close asked for during the ping
                }
            });
        }
        armTimer();
    }

    void closeWith(std::uint16_t code, const char *reason)
    {
        if (m_closing)
        {
            return;
        }
        if (m_writing || m_pinging)
        {
            m_closeAfterWrite = true; // after the write (or ping) in progress; the timer bounds the wait
            m_pendingCloseCode = code;
            m_pendingCloseReason = reason;
            m_closeRequestedNs = monoNs();
            return;
        }
        m_closing = true;
        m_closingNs = monoNs();
        countClose(code);
        m_ws.async_close(websocket::close_reason(static_cast<websocket::close_code>(code), reason), [self = shared_from_this()](beast::error_code ec) {
            if (ec)
            {
                self->hardClose();
                return;
            }
#ifndef GW_NC_CLOSE_WAITS_FOR_READ
            // the close handshake is done: the connection (and an anonymous slot) is released now. No read may be
            // running (a close asked for while a client frame was handled stops the read loop), so this cannot wait
            // for one; when a read is running it also finishes, and finish() runs once
            self->finish();
#endif
            // test-only control GW_NC_CLOSE_WAITS_FOR_READ: only a running read loop finishes the connection, so a
            // close started from a client frame holds its slot until the timer's STREAM_WS_IDLE_MS
        });
    }

    void hardClose()
    {
        beast::error_code ignored;
        beast::get_lowest_layer(m_ws).socket().shutdown(tcp::socket::shutdown_both, ignored);
        beast::get_lowest_layer(m_ws).socket().close(ignored);
        finish();
    }

    void countClose(std::uint16_t code)
    {
        if (!m_closeCounted)
        {
            m_closeCounted = true;
            m_impl.counters.closed[closeSlot(code)].fetch_add(1, std::memory_order_relaxed);
        }
    }

    void finish()
    {
        if (m_finished)
        {
            return;
        }
        m_finished = true;
        m_timer.cancel();
        detachToken();
        if (m_outlet)
        {
            m_outlet->markGone();
        }
        if (m_opened)
        {
            StreamCommand c;
            c.kind = StreamCommand::Kind::GONE;
            c.connId = m_id;
            m_impl.commands.tryPush(std::move(c)); // a full ring is fine: the duty thread also sweeps closed outlets
        }
    }

    websocket::stream<beast::tcp_stream> m_ws;
    WsServer::Impl &m_impl;
    net::steady_timer m_timer;
    std::uint64_t m_id;
    beast::flat_buffer m_buffer;
    beast::flat_buffer m_readBuffer;
    std::optional<http::request_parser<http::empty_body>> m_parser;
    http::request<http::empty_body> m_request;
    std::shared_ptr<WsOutlet> m_outlet;
    std::string m_authorization;
    std::string m_apiKey;
    TokenBucketMs m_userOps; // the ring ops of a signed-in connection
    net::ip::address m_peer;
    std::string m_source; // the budget key of the client source, read from the request head
    bool m_headPending = true; // holds a STREAM_MAX_PENDING_HEADERS slot
    bool m_subprotocol = false;
    std::int64_t m_userId = 0;
    std::optional<Principal> m_principal;
    std::int64_t m_frameUserId = 0;
    bool m_anonymous = false; // counted in anonConnections
    bool m_sourceReserved = false; // holds one of its source's STREAM_SOURCE_MAX_CONNECTIONS
    bool m_sourcePending = false;  // and one of its STREAM_SOURCE_MAX_PENDING
    bool m_userReserved = false;
    std::optional<TokenBucketMs> m_anonOps; // subscribe and unsubscribe ops of an anonymous connection
    bool m_upgraded = false;
    bool m_opened = false;
    bool m_authPending = false;
    std::int64_t m_authDeadlineNs = -1;
    TokenChecks::TokenPtr m_token; // demo: the token, shared with its other connections
    bool m_revoked = false;
    bool m_writing = false;
    bool m_pinging = false;
    bool m_closing = false;
    bool m_closeAfterWrite = false;
    std::uint16_t m_pendingCloseCode = 1000;
    std::string m_pendingCloseReason;
    std::int64_t m_closeRequestedNs = 0;
    std::int64_t m_closingNs = 0;
    bool m_closeCounted = false;
    bool m_finished = false;
    std::int64_t m_lastActivityNs = 0;
    std::int64_t m_lastPingNs = 0;
};

TokenChecks::TokenPtr TokenChecks::attach(const Principal &principal, std::uint64_t connId, std::weak_ptr<WsConn> conn)
{
    std::string key = principal.tokenHash + ":" + std::to_string(principal.userId);
    std::lock_guard<std::mutex> lock(m_mutex);
    TokenPtr &slot = m_tokens[key];
    const bool added = !slot;
    if (added)
    {
        slot = std::make_shared<Token>(m_ioc);
        slot->key = std::move(key);
        slot->principal = principal;
    }
    const TokenPtr t = slot;
    t->conns.emplace(connId, std::move(conn));
    confirmed(*t, principal.verifiedMs);
    if (added)
    {
        schedule(t, t->confirmedNs.load(std::memory_order_relaxed) + spreadNs(0.7, 0.9) - monoNs());
    }
    return t;
}

void TokenChecks::detach(const TokenPtr &t, std::uint64_t connId)
{
    std::lock_guard<std::mutex> lock(m_mutex);
    t->conns.erase(connId);
    if (!t->conns.empty())
    {
        return;
    }
    t->timer.cancel();
    if (Token::State::DUE == t->state)
    {
        std::erase(m_due, t);
        t->state = Token::State::SCHEDULED;
    }
    const auto it = m_tokens.find(t->key);
    if (it != m_tokens.end() && it->second == t)
    {
        m_tokens.erase(it);
    }
}

void TokenChecks::clear()
{
    std::lock_guard<std::mutex> lock(m_mutex);
    m_due.clear();
    m_tokens.clear();
}

// Under m_mutex. A cached confirmation can be older than the one held.
void TokenChecks::confirmed(Token &t, std::int64_t verifiedMs)
{
    const std::int64_t atNs = monoNs() - std::max<std::int64_t>(0, m_auth.nowMs() - verifiedMs) * 1'000'000LL;
    if (atNs > t.confirmedNs.load(std::memory_order_relaxed))
    {
        t.confirmedNs.store(atNs, std::memory_order_release);
    }
}

// Under m_mutex.
std::int64_t TokenChecks::spreadNs(double from, double to)
{
    return static_cast<std::int64_t>(static_cast<double>(m_settings.demoRevalidateMs) * 1e6 *
        std::uniform_real_distribution<double>(from, to)(m_random));
}

// Under m_mutex.
void TokenChecks::schedule(const TokenPtr &t, std::int64_t inNs)
{
    t->state = Token::State::SCHEDULED;
    t->timer.expires_after(std::chrono::nanoseconds(std::max<std::int64_t>(0, inNs)));
    t->timer.async_wait([this, weak = std::weak_ptr<Token>(t)](beast::error_code ec) {
        const TokenPtr token = weak.lock();
        if (!ec && token)
        {
            due(token);
        }
    });
}

void TokenChecks::due(const TokenPtr &t)
{
    {
        std::lock_guard<std::mutex> lock(m_mutex);
        if (t->conns.empty() || Token::State::SCHEDULED != t->state)
        {
            return;
        }
        t->state = Token::State::DUE;
        m_due.push_back(t);
    }
    ask();
}

void TokenChecks::ask()
{
    for (;;)
    {
        TokenPtr t;
        {
            std::lock_guard<std::mutex> lock(m_mutex);
            if (m_due.empty() || m_asked >= m_settings.demoChecksInFlight)
            {
                return;
            }
            t = std::move(m_due.front());
            m_due.pop_front();
            t->state = Token::State::ASKED;
            m_asked++;
        }
        m_auth.revalidateDemo(t->principal, [this, t](AuthResult result) {
            net::post(m_ioc, [this, t, result = std::move(result)] { answered(t, result); });
        });
    }
}

void TokenChecks::answered(const TokenPtr &t, const AuthResult &result)
{
    std::unordered_map<std::uint64_t, std::weak_ptr<WsConn>> closing;
    {
        std::lock_guard<std::mutex> lock(m_mutex);
        m_asked--;
        if (t->conns.empty())
        {
            // its last connection went meanwhile
        }
        else if (AuthOutcome::OK == result.outcome)
        {
            confirmed(*t, result.principal.verifiedMs);
            schedule(t, t->confirmedNs.load(std::memory_order_relaxed) + spreadNs(0.7, 0.9) - monoNs());
        }
#ifndef GW_NC_CLOSE_ON_BUSY_RECHECK
        else if (AuthOutcome::UNAVAILABLE == result.outcome || AuthOutcome::BUSY == result.outcome
#ifdef GW_NC_REVOKED_ASKS_AGAIN
            || AuthOutcome::UNAUTHORIZED == result.outcome
#endif
        )
        {
            // no answer about the token: asked again 0.1 to 0.3 of the interval from now, spread for the same reason;
            // the last confirmation keeps counting
            m_counters.authRechecksUnanswered.fetch_add(1, std::memory_order_relaxed);
            schedule(t, spreadNs(0.1, 0.3));
        }
#endif
        else
        {
            closing.swap(t->conns);
            m_tokens.erase(t->key);
        }
    }
    for (const auto &[id, weak] : closing)
    {
        if (const std::shared_ptr<WsConn> c = weak.lock())
        {
            net::post(c->executor(), [c] { c->onRevoked(); });
        }
    }
    ask();
}

void Waker::run()
{
    std::weak_ptr<WsConn> conn;
    for (;;)
    {
        const std::uint32_t seen = m_signal.load(std::memory_order_acquire);
        bool any = false;
        while (m_ring.tryPop(conn))
        {
            any = true;
            if (auto c = conn.lock())
            {
                net::post(c->executor(), [c] { c->onKick(); });
            }
        }
        if (m_stop.load(std::memory_order_acquire))
        {
            break;
        }
        if (!any)
        {
            m_signal.wait(seen, std::memory_order_acquire);
        }
    }
    m_finished.store(true, std::memory_order_release);
}

}

void WsServer::Impl::accept()
{
    acceptor.async_accept(net::make_strand(ioc), [this](beast::error_code ec, tcp::socket socket) {
        if (ec)
        {
            if (ec == net::error::operation_aborted || !acceptor.is_open())
            {
                return;
            }
            accept();
            return;
        }
        // Before the request head only instance-wide bounds apply: the client source is read from the head (behind
        // the same-host TLS terminator every peer is that terminator), so no per-source quota can be keyed here.
        beast::error_code peerEc;
        const tcp::endpoint peer = socket.remote_endpoint(peerEc);
        if (counters.connections.load(std::memory_order_relaxed) >= settings.maxConnections || peerEc)
        {
            counters.refused.fetch_add(1, std::memory_order_relaxed);
            beast::error_code ignored;
            socket.close(ignored);
        }
        else if (!reserveHead())
        {
            counters.headersRefused.fetch_add(1, std::memory_order_relaxed);
            beast::error_code ignored;
            socket.close(ignored);
        }
        else
        {
            counters.connections.fetch_add(1, std::memory_order_relaxed);
#ifndef GW_NC_NAGLE
            beast::error_code noDelayEc; // a small frame behind another must not wait for the client's delayed ACK
            socket.set_option(tcp::no_delay(true), noDelayEc);
#endif
            if (settings.sendBufferBytes > 0)
            {
                beast::error_code ignored;
                socket.set_option(net::socket_base::send_buffer_size(static_cast<int>(
                    std::min<std::int64_t>(settings.sendBufferBytes, INT32_MAX))), ignored);
            }
            std::make_shared<WsConn>(std::move(socket), *this, peer.address())->start();
        }
        accept();
    });
}

WsServer::WsServer(WsServerSettings settings, Authenticator &auth, CommandRing &commands) :
    m_impl(std::make_unique<Impl>(std::move(settings), auth, commands))
{
}

WsServer::~WsServer()
{
    stop(2000);
}

TrustedProxyUse WsServer::proxyUse() const noexcept
{
    return m_impl->sources.use();
}

const WsCounters &WsServer::counters() const noexcept
{
    return m_impl->counters;
}

void WsServer::setEdge(EdgeAnswer edge)
{
    m_impl->edge = std::move(edge);
}

std::uint16_t WsServer::boundPort() const noexcept
{
    return m_impl->port;
}

bool WsServer::bind(std::string &error)
{
    beast::error_code ec;
    const net::ip::address address =
        net::ip::make_address("localhost" == m_impl->settings.host ? "127.0.0.1" : m_impl->settings.host, ec);
    if (ec)
    {
        error = "'" + m_impl->settings.host + "' is not an IP address";
        return false;
    }
    if (!address.is_loopback())
    {
        error = "refusing plaintext WebSocket on non-loopback address '" + m_impl->settings.host +
            "': use a loopback backend behind a same-host TLS terminator";
        return false;
    }
    const tcp::endpoint endpoint(address, m_impl->settings.port);
    m_impl->acceptor.open(endpoint.protocol(), ec);
    if (!ec)
    {
        m_impl->acceptor.set_option(net::socket_base::reuse_address(true), ec);
    }
    if (!ec)
    {
        m_impl->acceptor.bind(endpoint, ec);
    }
    if (!ec)
    {
        m_impl->acceptor.listen(net::socket_base::max_listen_connections, ec);
    }
    if (ec)
    {
        error = "cannot listen on " + m_impl->settings.host + ":" + std::to_string(m_impl->settings.port) + ": " +
            ec.message();
        return false;
    }
    m_impl->port = m_impl->acceptor.local_endpoint().port();
    return true;
}

void WsServer::start()
{
    m_impl->waker.start(m_impl->settings.threadPrefix);
    m_impl->accept();
    std::lock_guard<std::mutex> lock(m_impl->mutex);
    for (int i = 0; i < m_impl->settings.ioThreads; ++i)
    {
        m_impl->running++;
        m_impl->threads.emplace_back([this, i] {
            char name[16];
            std::snprintf(name, sizeof(name), "%s-io-%d", m_impl->settings.threadPrefix.c_str(), i);
            pthread_setname_np(pthread_self(), name);
            m_impl->ioc.run();
            std::lock_guard<std::mutex> l(m_impl->mutex);
            m_impl->running--;
            m_impl->cv.notify_all();
        });
    }
    m_accepting.store(true, std::memory_order_release);
}

bool WsServer::stop(std::int64_t boundMs)
{
    m_accepting.store(false, std::memory_order_release);
    net::post(m_impl->acceptor.get_executor(), [impl = m_impl.get()] {
        beast::error_code ignored;
        impl->acceptor.close(ignored);
    });
    m_impl->ioc.stop();
    bool ok = true;
    std::vector<std::thread> threads;
    {
        std::unique_lock<std::mutex> lock(m_impl->mutex);
        threads.swap(m_impl->threads);
        if (!m_impl->cv.wait_for(lock, std::chrono::milliseconds(boundMs), [this] { return 0 == m_impl->running; }))
        {
            for (std::thread &t : threads)
            {
                t.detach();
            }
            threads.clear();
            ok = false;
        }
    }
    for (std::thread &t : threads)
    {
        t.join();
    }
    return m_impl->waker.stop(boundMs) && ok;
}

}}}
