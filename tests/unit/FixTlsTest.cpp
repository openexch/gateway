// The FIX transport (fix/FixTransport.h) and listener (fix/FixListener.h), over loopback with TLS material made at
// test time. A small echo consumer stands in for the session layer.
//
// Cases:
//   fix_transport_plaintext_needs_both  plaintext only with FIX_TLS=off and FIX_ALLOW_PLAINTEXT=1; every other
//                                       combination, and a TLS setting in plaintext mode, is a problem
//   fix_tls_material_refusals           missing, unreadable, not PEM, encrypted, mismatched and too-weak material is
//                                       refused naming the setting and the path; good EC and RSA material loads
//   fix_tls_handshake_and_echo          a TLS 1.3 client: the handshake, bytes both ways, a local close with
//                                       close_notify after the queued bytes (1 MiB) are out, the close cause
//   fix_tls_version_floor               a TLS 1.2 client is refused by the 1.3 floor and accepted by the 1.2 floor
//   fix_tls_cipher_policy               TLS 1.2 without ECDHE or without an AEAD cipher is refused
//   fix_tls_plaintext_to_tls_port       a plaintext FIX Logon sent to the TLS port is refused: no answer, closed
//   fix_tls_handshake_timeout           a silent client and a stalled ClientHello are closed at the handshake timeout
//   fix_tls_connection_cap              above the cap a connection is closed at accept, handshakes counted; a freed
//                                       slot is usable again
//   fix_tls_shutdown_open_connections   stop() with open connections: every handler closed LISTENER_STOPPED, every
//                                       client sees the close, the threads joined inside the bound
//   fix_tls_peer_close                  the client's close reaches the handler as PEER_CLOSED
//   fix_plaintext_mode_echo             the development plaintext listener carries bytes; the listener refuses a mode
//                                       without its material (and plaintext with TLS material)
//   fix_listener_bind_in_use            binding a port in use is an error naming the address

#include <poll.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <functional>
#include <map>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include <boost/asio/connect.hpp>
#include <boost/asio/io_context.hpp>
#include <boost/asio/ip/tcp.hpp>
#include <boost/asio/ssl.hpp>
#include <boost/asio/write.hpp>
#include <openssl/ssl.h>

#include "Check.h"
#include "FixListener.h"
#include "FixTransport.h"
#include "TlsTestMaterial.h"
#include "gateway/common/Environment.h"

using namespace openexchange::gateway;
namespace net = boost::asio;
namespace ssl = boost::asio::ssl;
using tcp = net::ip::tcp;

namespace {

std::int64_t nowMs()
{
    return std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now().time_since_epoch())
        .count();
}

bool anyContains(const std::vector<std::string> &errors, const std::string &text)
{
    for (const std::string &e : errors)
    {
        if (e.find(text) != std::string::npos)
        {
            return true;
        }
    }
    return false;
}

std::string joined(const std::vector<std::string> &errors)
{
    std::string out;
    for (const std::string &e : errors)
    {
        out += (out.empty() ? "" : " | ") + e;
    }
    return out;
}

// ---- material

struct Material
{
    gwtest::TlsTestDir dir;
    fix::FixTransportSettings settings;
    std::shared_ptr<fix::TlsMaterial> tls;

    explicit Material(fix::TlsMinVersion floor = fix::TlsMinVersion::TLS1_3, bool rsa = false)
    {
        gwtest::Pkey key = rsa ? gwtest::rsaKey(2048) : gwtest::ecKey();
        dir.write("cert.pem", gwtest::selfSignedPem(key.get()));
        dir.write("key.pem", gwtest::keyPem(key.get()));
        settings.mode = fix::FixTransportMode::TLS;
        settings.minVersion = floor;
        settings.certFile = dir.path("cert.pem");
        settings.keyFile = dir.path("key.pem");
        std::vector<std::string> errors;
        tls = fix::loadTlsMaterial(settings, errors);
        CHECK_MSG(tls && errors.empty(), joined(errors));
    }
};

// ---- the stand-in for the session layer: echoes bytes; "close\n" closes, "big\n" writes 1 MiB and closes

class EchoConsumer;

class EchoHandler final : public fix::FixStreamHandler
{
public:
    EchoHandler(EchoConsumer &owner, std::shared_ptr<fix::FixStream> stream) : m_owner(owner), m_stream(std::move(stream))
    {
    }
    void onBytes(std::string_view bytes) override;
    void onClosed(fix::CloseCause cause) override;

private:
    EchoConsumer &m_owner;
    std::shared_ptr<fix::FixStream> m_stream;
    std::string m_line;
};

class EchoConsumer final : public fix::FixStreamConsumer
{
public:
    static constexpr std::size_t BIG = 1 << 20;

    std::shared_ptr<fix::FixStreamHandler> onAccepted(std::shared_ptr<fix::FixStream> stream) override
    {
        std::lock_guard<std::mutex> lock(mutex);
        CHECK(stream->onStrand());
        modes.push_back(stream->mode());
        peers.push_back(stream->peer().to_string());
        ++accepted;
        cv.notify_all();
        return std::make_shared<EchoHandler>(*this, std::move(stream));
    }

    void closed(fix::CloseCause cause)
    {
        std::lock_guard<std::mutex> lock(mutex);
        closes.push_back(cause);
        cv.notify_all();
    }

    bool waitFor(const std::function<bool()> &pred, std::int64_t ms)
    {
        std::unique_lock<std::mutex> lock(mutex);
        return cv.wait_for(lock, std::chrono::milliseconds(ms), pred);
    }

    int acceptedCount()
    {
        std::lock_guard<std::mutex> lock(mutex);
        return accepted;
    }

    std::mutex mutex;
    std::condition_variable cv;
    int accepted = 0;
    std::vector<fix::FixTransportMode> modes;
    std::vector<std::string> peers;
    std::vector<fix::CloseCause> closes;
};

void EchoHandler::onBytes(std::string_view bytes)
{
    CHECK(m_stream->onStrand());
    m_line.append(bytes);
    std::size_t nl;
    while (std::string::npos != (nl = m_line.find('\n')))
    {
        const std::string one = m_line.substr(0, nl + 1);
        m_line.erase(0, nl + 1);
        if ("close\n" == one)
        {
            m_stream->close();
            return;
        }
        if ("big\n" == one)
        {
            for (std::size_t sent = 0; sent < EchoConsumer::BIG; sent += 4096)
            {
                m_stream->write(std::string(4096, 'x'));
            }
            CHECK(m_stream->queuedBytes() > 0);
            m_stream->close();
            m_stream->write("dropped after close");
            return;
        }
        m_stream->write(one);
    }
}

void EchoHandler::onClosed(fix::CloseCause cause)
{
    CHECK(m_stream->onStrand());
    m_owner.closed(cause);
    m_stream.reset();
}

// ---- a listener on an ephemeral loopback port

struct Server
{
    EchoConsumer consumer;
    std::unique_ptr<fix::FixListener> listener;

    Server(fix::FixListenerSettings s, fix::FixTransportMode mode, std::shared_ptr<fix::TlsMaterial> tls)
    {
        s.host = "127.0.0.1";
        s.port = 0;
        listener = std::make_unique<fix::FixListener>(s, mode, std::move(tls), consumer);
        std::string error;
        CHECK_MSG(listener->bind(error), error);
        listener->start();
    }
    std::uint16_t port() const { return listener->boundPort(); }
};

// ---- clients with bounded waits (every operation runs on the client's own io_context for at most `ms`)

template<typename Start>
boost::system::error_code runFor(net::io_context &ioc, std::int64_t ms, Start start, const std::function<void()> &onTimeout)
{
    bool done = false;
    boost::system::error_code result;
    ioc.restart();
    start([&](const boost::system::error_code &ec) {
        done = true;
        result = ec;
    });
    const std::int64_t until = nowMs() + ms;
    while (!done && nowMs() < until)
    {
        ioc.run_one_for(std::chrono::milliseconds(until - nowMs()));
    }
    if (!done)
    {
        onTimeout();
        ioc.run_for(std::chrono::milliseconds(500));
        return net::error::timed_out;
    }
    return result;
}

struct TlsClient
{
    net::io_context ioc;
    ssl::context ctx{ ssl::context::tls_client };
    std::unique_ptr<ssl::stream<tcp::socket>> stream;

    TlsClient(int minVersion, int maxVersion, const char *tls12Ciphers = nullptr)
    {
        SSL_CTX *c = ctx.native_handle();
        if (minVersion < TLS1_2_VERSION)
        {
            SSL_CTX_set_security_level(c, 0);
        }
        SSL_CTX_set_min_proto_version(c, minVersion);
        SSL_CTX_set_max_proto_version(c, maxVersion);
        if (nullptr != tls12Ciphers)
        {
            SSL_CTX_set_cipher_list(c, tls12Ciphers);
        }
        ctx.set_verify_mode(ssl::verify_none);
        stream = std::make_unique<ssl::stream<tcp::socket>>(ioc, ctx);
    }

    boost::system::error_code connect(std::uint16_t port, std::int64_t ms = 5000)
    {
        boost::system::error_code ec;
        stream->next_layer().connect(tcp::endpoint(net::ip::make_address("127.0.0.1"), port), ec);
        if (ec)
        {
            return ec;
        }
        return runFor(
            ioc, ms, [&](auto done) { stream->async_handshake(ssl::stream_base::client, done); },
            [&] { stream->next_layer().close(); });
    }

    boost::system::error_code write(const std::string &bytes, std::int64_t ms = 5000)
    {
        return runFor(
            ioc, ms,
            [&](auto done) {
                net::async_write(*stream, net::buffer(bytes),
                    [done](const boost::system::error_code &ec, std::size_t) { done(ec); });
            },
            [&] { stream->next_layer().close(); });
    }

    // Reads until `want` bytes arrived, the stream ended, or `ms` passed; `end` is how it ended.
    std::string read(std::size_t want, std::int64_t ms, boost::system::error_code &end)
    {
        std::string got;
        const std::int64_t until = nowMs() + ms;
        while (got.size() < want)
        {
            const std::int64_t left = until - nowMs();
            if (left <= 0)
            {
                end = net::error::timed_out;
                return got;
            }
            char buffer[65536];
            std::size_t n = 0;
            end = runFor(
                ioc, left,
                [&](auto done) {
                    stream->async_read_some(net::buffer(buffer),
                        [done, &n](const boost::system::error_code &ec, std::size_t k) {
                            n = k;
                            done(ec);
                        });
                },
                [&] { stream->next_layer().close(); });
            got.append(buffer, n);
            if (end)
            {
                return got;
            }
        }
        end = {};
        return got;
    }

    int version() { return SSL_version(stream->native_handle()); }
    void closeSocket()
    {
        boost::system::error_code ignored;
        stream->next_layer().close(ignored);
    }
};

// A raw TCP client (no TLS): blocking connect and send, reads bounded by poll.
struct RawClient
{
    int fd = -1;

    explicit RawClient(std::uint16_t port)
    {
        fd = ::socket(AF_INET, SOCK_STREAM, 0);
        sockaddr_in a{};
        a.sin_family = AF_INET;
        a.sin_port = htons(port);
        a.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
        CHECK(0 == ::connect(fd, reinterpret_cast<sockaddr *>(&a), sizeof(a)));
    }
    ~RawClient()
    {
        if (fd >= 0)
        {
            ::close(fd);
        }
    }
    void send(const std::string &bytes) { CHECK(static_cast<ssize_t>(bytes.size()) == ::send(fd, bytes.data(), bytes.size(), MSG_NOSIGNAL)); }

    // True when the server closed the connection inside `ms` (EOF or reset); `got` holds what arrived before.
    bool closedWithin(std::int64_t ms, std::string &got)
    {
        const std::int64_t until = nowMs() + ms;
        for (;;)
        {
            const std::int64_t left = until - nowMs();
            if (left <= 0)
            {
                return false;
            }
            pollfd p{ fd, POLLIN, 0 };
            const int r = ::poll(&p, 1, static_cast<int>(left));
            if (r <= 0)
            {
                continue;
            }
            char buffer[4096];
            const ssize_t n = ::recv(fd, buffer, sizeof(buffer), 0);
            if (n <= 0)
            {
                return true;
            }
            got.append(buffer, static_cast<std::size_t>(n));
        }
    }
};

fix::FixListenerSettings listenerSettings()
{
    fix::FixListenerSettings s;
    s.ioThreads = 2;
    s.maxConnections = 16;
    s.handshakeTimeoutMs = 5000;
    s.closeTimeoutMs = 1000;
    s.threadPrefix = "fxt";
    return s;
}

std::vector<std::string> transportProblems(const std::map<std::string, std::string> &vars, fix::FixTransportSettings &out)
{
    MapEnvironment env(vars);
    SettingsReader r(env);
    out = fix::readFixTransportSettings(r);
    r.refuseUnknown({ "FIX_" });
    return r.errors();
}

}

TEST(fix_transport_plaintext_needs_both)
{
    fix::FixTransportSettings s;
    // TLS by default: the certificate and key are required
    std::vector<std::string> e = transportProblems({}, s);
    CHECK(fix::FixTransportMode::TLS == s.mode && 2 == e.size() && anyContains(e, "FIX_TLS_CERT_FILE") &&
        anyContains(e, "FIX_TLS_KEY_FILE"));
    e = transportProblems({ { "FIX_TLS_CERT_FILE", "/c" }, { "FIX_TLS_KEY_FILE", "/k" } }, s);
    CHECK(e.empty() && fix::FixTransportMode::TLS == s.mode && fix::TlsMinVersion::TLS1_3 == s.minVersion &&
        "/c" == s.certFile && "/k" == s.keyFile);
    e = transportProblems({ { "FIX_TLS_CERT_FILE", "/c" }, { "FIX_TLS_KEY_FILE", "/k" }, { "FIX_TLS_MIN_VERSION", "1.2" } }, s);
    CHECK(e.empty() && fix::TlsMinVersion::TLS1_2 == s.minVersion);
    for (const char *bad : { "1.1", "1.0", "TLS1.3", "", "1.3 " })
    {
        e = transportProblems({ { "FIX_TLS_CERT_FILE", "/c" }, { "FIX_TLS_KEY_FILE", "/k" }, { "FIX_TLS_MIN_VERSION", bad } }, s);
        CHECK_MSG(1 == e.size() && anyContains(e, "FIX_TLS_MIN_VERSION"), std::string("min version '") + bad + "'");
    }
    // both settings: plaintext, and nothing else needed
    e = transportProblems({ { "FIX_TLS", "off" }, { "FIX_ALLOW_PLAINTEXT", "1" } }, s);
    CHECK(e.empty() && fix::FixTransportMode::PLAINTEXT == s.mode);
    // one of the two alone is refused
    e = transportProblems({ { "FIX_TLS", "off" } }, s);
    CHECK_MSG(1 == e.size() && anyContains(e, "FIX_TLS=off needs FIX_ALLOW_PLAINTEXT=1"), "plaintext allowed by one setting");
    e = transportProblems({ { "FIX_TLS", "off" }, { "FIX_ALLOW_PLAINTEXT", "0" } }, s);
    CHECK_MSG(1 == e.size(), "plaintext allowed by one setting");
    e = transportProblems({ { "FIX_ALLOW_PLAINTEXT", "1" }, { "FIX_TLS_CERT_FILE", "/c" }, { "FIX_TLS_KEY_FILE", "/k" } }, s);
    CHECK(1 == e.size() && anyContains(e, "FIX_ALLOW_PLAINTEXT=1 needs FIX_TLS=off"));
    e = transportProblems({ { "FIX_TLS", "on" }, { "FIX_ALLOW_PLAINTEXT", "1" }, { "FIX_TLS_CERT_FILE", "/c" },
                              { "FIX_TLS_KEY_FILE", "/k" } },
        s);
    CHECK(1 == e.size() && fix::FixTransportMode::TLS == s.mode);
    // strict values
    for (const char *bad : { "OFF", "0", "false", "", "no" })
    {
        e = transportProblems({ { "FIX_TLS", bad }, { "FIX_ALLOW_PLAINTEXT", "1" } }, s);
        CHECK_MSG(!e.empty(), std::string("FIX_TLS='") + bad + "'");
    }
    e = transportProblems({ { "FIX_TLS", "off" }, { "FIX_ALLOW_PLAINTEXT", "yes" } }, s);
    CHECK(!e.empty());
    // a TLS setting in plaintext mode is a problem
    for (const char *name : { "FIX_TLS_CERT_FILE", "FIX_TLS_KEY_FILE", "FIX_TLS_MIN_VERSION" })
    {
        e = transportProblems({ { "FIX_TLS", "off" }, { "FIX_ALLOW_PLAINTEXT", "1" }, { name, "x" } }, s);
        CHECK_MSG(1 == e.size() && anyContains(e, std::string(name) + " is set but FIX_TLS=off"), name);
    }
}

TEST(fix_tls_material_refusals)
{
    gwtest::TlsTestDir dir;
    gwtest::Pkey ec = gwtest::ecKey();
    gwtest::Pkey other = gwtest::ecKey();
    gwtest::Pkey rsa = gwtest::rsaKey(2048);
    gwtest::Pkey weak = gwtest::rsaKey(1024);
    dir.write("ec.crt", gwtest::selfSignedPem(ec.get()));
    dir.write("ec.key", gwtest::keyPem(ec.get()));
    dir.write("other.key", gwtest::keyPem(other.get()));
    dir.write("rsa.crt", gwtest::selfSignedPem(rsa.get()));
    dir.write("rsa.key", gwtest::keyPem(rsa.get()));
    dir.write("weak.crt", gwtest::selfSignedPem(weak.get()));
    dir.write("weak.key", gwtest::keyPem(weak.get()));
    dir.write("enc.key", gwtest::keyPem(ec.get(), "a passphrase"));
    dir.write("garbage", "not a pem file\n");
    dir.write("empty", "");

    auto load = [&](const std::string &cert, const std::string &key, std::vector<std::string> &errors) {
        fix::FixTransportSettings s;
        s.certFile = cert.empty() ? std::string() : dir.path(cert);
        s.keyFile = key.empty() ? std::string() : dir.path(key);
        errors.clear();
        return fix::loadTlsMaterial(s, errors);
    };
    std::vector<std::string> e;
    CHECK_MSG(load("ec.crt", "ec.key", e) && e.empty(), joined(e));
    CHECK_MSG(load("rsa.crt", "rsa.key", e) && e.empty(), joined(e));

    CHECK(!load("missing.crt", "ec.key", e) && 1 == e.size() &&
        anyContains(e, "FIX_TLS_CERT_FILE: cannot read " + dir.path("missing.crt")));
    CHECK(!load("ec.crt", "missing.key", e) && 1 == e.size() &&
        anyContains(e, "FIX_TLS_KEY_FILE: cannot read " + dir.path("missing.key")));
    CHECK(!load("missing.crt", "missing.key", e) && 2 == e.size());
    CHECK(!load("garbage", "ec.key", e) && anyContains(e, "FIX_TLS_CERT_FILE " + dir.path("garbage")));
    CHECK(!load("empty", "ec.key", e) && anyContains(e, "FIX_TLS_CERT_FILE " + dir.path("empty")));
    CHECK(!load("ec.crt", "garbage", e) && anyContains(e, "FIX_TLS_KEY_FILE " + dir.path("garbage")));
    CHECK(!load("ec.crt", "ec.crt", e) && anyContains(e, "FIX_TLS_KEY_FILE"));
    CHECK_MSG(!load("ec.crt", "enc.key", e) && anyContains(e, "FIX_TLS_KEY_FILE " + dir.path("enc.key")),
        "an encrypted key was loaded: " + joined(e));
    CHECK_MSG(!load("ec.crt", "other.key", e) && anyContains(e, "FIX_TLS_KEY_FILE " + dir.path("other.key")),
        "a key of another certificate was loaded: " + joined(e));
    CHECK(!load("rsa.crt", "ec.key", e) && !e.empty());
    CHECK_MSG(!load("weak.crt", "weak.key", e) && anyContains(e, "FIX_TLS_CERT_FILE " + dir.path("weak.crt")),
        "a 1024-bit RSA certificate was loaded: " + joined(e));
    if (0 != geteuid())
    {
        chmod(dir.path("ec.key").c_str(), 0);
        CHECK(!load("ec.crt", "ec.key", e) && 1 == e.size() &&
            anyContains(e, "FIX_TLS_KEY_FILE: cannot read " + dir.path("ec.key")));
    }
}

TEST(fix_tls_handshake_and_echo)
{
    Material m;
    Server server(listenerSettings(), fix::FixTransportMode::TLS, m.tls);
    TlsClient client(TLS1_2_VERSION, TLS1_3_VERSION);
    const boost::system::error_code hs = client.connect(server.port());
    CHECK_MSG(!hs, hs.message());
    CHECK(TLS1_3_VERSION == client.version());
    CHECK(server.consumer.waitFor([&] { return 1 == server.consumer.accepted; }, 3000));
    CHECK(1 == server.consumer.modes.size() && fix::FixTransportMode::TLS == server.consumer.modes[0]);
    CHECK(1 == server.consumer.peers.size() && "127.0.0.1" == server.consumer.peers[0]);
    CHECK(!client.write("hello\nworld\n"));
    boost::system::error_code end;
    CHECK("hello\nworld\n" == client.read(12, 3000, end));
    // the server writes 1 MiB, then closes: every byte arrives before the close, and the close is a clean close_notify
    CHECK(!client.write("big\n"));
    const std::string big = client.read(EchoConsumer::BIG + 1, 10000, end);
    CHECK_MSG(EchoConsumer::BIG == big.size(), std::to_string(big.size()) + " bytes before the close");
    CHECK_MSG(end == net::error::eof, "the close was not a clean close_notify: " + end.message());
    client.closeSocket();
    CHECK(server.consumer.waitFor([&] { return 1 == server.consumer.closes.size(); }, 3000));
    CHECK(1 == server.consumer.closes.size() && fix::CloseCause::LOCAL_CLOSE == server.consumer.closes[0]);
    CHECK(server.consumer.waitFor([&] { return 0 == server.listener->connections(); }, 3000));
    CHECK(0 == server.listener->handshakeFailures() && 0 == server.listener->handshakeTimeouts());
    CHECK(server.listener->stop(3000));
}

TEST(fix_tls_version_floor)
{
    {
        Material m(fix::TlsMinVersion::TLS1_3);
        Server server(listenerSettings(), fix::FixTransportMode::TLS, m.tls);
        TlsClient tls12(TLS1_2_VERSION, TLS1_2_VERSION);
        const boost::system::error_code hs = tls12.connect(server.port());
        CHECK_MSG(hs, "TLS 1.2 handshake accepted below the floor");
        CHECK(server.consumer.waitFor([&] { return 1 == server.listener->handshakeFailures(); }, 3000));
        CHECK_MSG(0 == server.consumer.acceptedCount(), "TLS 1.2 handshake accepted below the floor");
        TlsClient tls11(TLS1_VERSION, TLS1_1_VERSION);
        CHECK(tls11.connect(server.port()));
        TlsClient tls13(TLS1_3_VERSION, TLS1_3_VERSION);
        CHECK(!tls13.connect(server.port()) && TLS1_3_VERSION == tls13.version());
        CHECK(server.consumer.waitFor([&] { return 1 == server.consumer.accepted; }, 3000));
        CHECK(server.listener->stop(3000));
    }
    {
        // the control of the case above: the same client against the 1.2 floor completes its handshake
        Material m(fix::TlsMinVersion::TLS1_2);
        Server server(listenerSettings(), fix::FixTransportMode::TLS, m.tls);
        TlsClient tls12(TLS1_2_VERSION, TLS1_2_VERSION);
        const boost::system::error_code hs = tls12.connect(server.port());
        CHECK_MSG(!hs, hs.message());
        CHECK(TLS1_2_VERSION == tls12.version());
        CHECK(server.consumer.waitFor([&] { return 1 == server.consumer.accepted; }, 3000));
        CHECK(!tls12.write("ping\n"));
        boost::system::error_code end;
        CHECK("ping\n" == tls12.read(5, 3000, end));
        // below 1.2: never
        TlsClient tls11(TLS1_VERSION, TLS1_1_VERSION);
        CHECK(tls11.connect(server.port()));
        TlsClient tls13(TLS1_2_VERSION, TLS1_3_VERSION);
        CHECK(!tls13.connect(server.port()) && TLS1_3_VERSION == tls13.version());
        CHECK(server.listener->stop(3000));
    }
}

TEST(fix_tls_cipher_policy)
{
    // an RSA certificate, so that RSA key exchange and DHE-RSA would be possible if the policy allowed them
    Material m(fix::TlsMinVersion::TLS1_2, true);
    Server server(listenerSettings(), fix::FixTransportMode::TLS, m.tls);
    // CBC (no AEAD) with ECDHE: refused
    TlsClient cbc(TLS1_2_VERSION, TLS1_2_VERSION, "ECDHE-RSA-AES128-SHA256:ECDHE-RSA-AES256-SHA");
    CHECK_MSG(cbc.connect(server.port()), "a TLS 1.2 CBC cipher was accepted");
    // AEAD without ECDHE: refused
    TlsClient noEcdhe(TLS1_2_VERSION, TLS1_2_VERSION, "AES128-GCM-SHA256:AES256-GCM-SHA384:DHE-RSA-AES128-GCM-SHA256");
    CHECK_MSG(noEcdhe.connect(server.port()), "a TLS 1.2 cipher without ECDHE was accepted");
    // ECDHE with AES-GCM: accepted
    TlsClient good(TLS1_2_VERSION, TLS1_2_VERSION, "ECDHE-RSA-AES128-GCM-SHA256");
    CHECK(!good.connect(server.port()));
    CHECK(server.consumer.waitFor([&] { return 1 == server.consumer.accepted; }, 3000));
    CHECK(2 == server.listener->handshakeFailures());
    CHECK(server.listener->stop(3000));
}

TEST(fix_tls_plaintext_to_tls_port)
{
    Material m;
    Server server(listenerSettings(), fix::FixTransportMode::TLS, m.tls);
    RawClient raw(server.port());
    raw.send(std::string("8=FIX.4.4\x01" "9=70\x01" "35=A\x01" "34=1\x01" "49=CLIENT1\x01" "52=20261128-12:00:00\x01"
                         "56=OEXCH\x01" "98=0\x01" "108=30\x01" "141=Y\x01" "10=000\x01"));
    std::string got;
    CHECK_MSG(raw.closedWithin(3000, got), "plaintext to the TLS port held open");
    CHECK_MSG(got.find("8=FIX") == std::string::npos, "a FIX answer on the TLS port");
    CHECK(server.consumer.waitFor([&] { return 1 == server.listener->handshakeFailures(); }, 3000));
    CHECK(0 == server.consumer.acceptedCount());
    // the listener goes on serving TLS clients
    TlsClient client(TLS1_3_VERSION, TLS1_3_VERSION);
    CHECK(!client.connect(server.port()));
    CHECK(server.listener->stop(3000));
}

TEST(fix_tls_handshake_timeout)
{
    Material m;
    fix::FixListenerSettings s = listenerSettings();
    s.handshakeTimeoutMs = 300;
    Server server(s, fix::FixTransportMode::TLS, m.tls);
    {
        RawClient silent(server.port());
        const std::int64_t start = nowMs();
        std::string got;
        const bool closed = silent.closedWithin(3000, got);
        const std::int64_t took = nowMs() - start;
        CHECK_MSG(closed, "silent connection held past the handshake timeout");
        CHECK_MSG(!closed || took >= 250, "closed after " + std::to_string(took) + " ms, before the timeout");
        CHECK(got.empty());
    }
    {
        // a ClientHello record header, then nothing
        RawClient stalled(server.port());
        stalled.send(std::string("\x16\x03\x01\x02\x00\x01", 6));
        std::string got;
        CHECK_MSG(stalled.closedWithin(3000, got), "silent connection held past the handshake timeout (stalled hello)");
    }
    CHECK(server.consumer.waitFor([&] { return 2 == server.listener->handshakeTimeouts(); }, 3000));
    CHECK(0 == server.consumer.acceptedCount());
    CHECK(server.consumer.waitFor([&] { return 0 == server.listener->connections(); }, 3000));
    // a client that completes its handshake in time is not closed by the timer
    TlsClient client(TLS1_3_VERSION, TLS1_3_VERSION);
    CHECK(!client.connect(server.port()));
    std::this_thread::sleep_for(std::chrono::milliseconds(600));
    CHECK(!client.write("still here\n"));
    boost::system::error_code end;
    CHECK("still here\n" == client.read(11, 3000, end));
    CHECK(server.listener->stop(3000));
}

TEST(fix_tls_connection_cap)
{
    Material m;
    fix::FixListenerSettings s = listenerSettings();
    s.maxConnections = 2;
    {
        Server server(s, fix::FixTransportMode::TLS, m.tls);
        TlsClient a(TLS1_3_VERSION, TLS1_3_VERSION);
        TlsClient b(TLS1_3_VERSION, TLS1_3_VERSION);
        CHECK(!a.connect(server.port()));
        CHECK(!b.connect(server.port()));
        CHECK(server.consumer.waitFor([&] { return 2 == server.consumer.accepted; }, 3000));
        RawClient third(server.port());
        std::string got;
        CHECK_MSG(third.closedWithin(2000, got), "a connection above the cap was held");
        CHECK(server.consumer.waitFor([&] { return 1 == server.listener->refusedConnections(); }, 3000));
        CHECK(2 == server.consumer.acceptedCount());
        // a freed slot is usable again
        CHECK(!a.write("close\n"));
        boost::system::error_code end;
        a.read(1, 3000, end);
        a.closeSocket();
        CHECK(server.consumer.waitFor([&] { return 1 == server.listener->connections(); }, 3000));
        TlsClient c(TLS1_3_VERSION, TLS1_3_VERSION);
        CHECK(!c.connect(server.port()));
        CHECK(server.consumer.waitFor([&] { return 3 == server.consumer.accepted; }, 3000));
        CHECK(server.listener->stop(3000));
    }
    {
        // handshakes in progress count: two silent connections fill the cap
        Server server(s, fix::FixTransportMode::TLS, m.tls);
        RawClient x(server.port());
        RawClient y(server.port());
        std::this_thread::sleep_for(std::chrono::milliseconds(200));
        RawClient z(server.port());
        std::string got;
        CHECK_MSG(z.closedWithin(2000, got), "a connection above the cap was held while handshakes were open");
        CHECK(server.consumer.waitFor([&] { return 1 == server.listener->refusedConnections(); }, 3000));
        CHECK(server.listener->stop(3000));
    }
}

TEST(fix_tls_shutdown_open_connections)
{
    Material m;
    Server server(listenerSettings(), fix::FixTransportMode::TLS, m.tls);
    std::vector<std::unique_ptr<TlsClient>> clients;
    for (int i = 0; i < 3; ++i)
    {
        clients.push_back(std::make_unique<TlsClient>(TLS1_3_VERSION, TLS1_3_VERSION));
        CHECK(!clients.back()->connect(server.port()));
    }
    CHECK(server.consumer.waitFor([&] { return 3 == server.consumer.accepted; }, 3000));
    RawClient handshaking(server.port()); // a connection still in its handshake is closed too
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
    const std::int64_t start = nowMs();
    CHECK_MSG(server.listener->stop(3000), "stop did not finish inside its bound");
    CHECK(nowMs() - start < 3000);
    CHECK(!server.listener->accepting());
    CHECK(3 == server.consumer.closes.size());
    for (const fix::CloseCause c : server.consumer.closes)
    {
        CHECK(fix::CloseCause::LISTENER_STOPPED == c);
    }
    CHECK(0 == server.listener->connections());
    for (auto &c : clients)
    {
        boost::system::error_code end;
        c->read(1, 2000, end);
        CHECK_MSG(end && end != net::error::timed_out, "a client did not see the stop: " + end.message());
    }
    std::string got;
    CHECK(handshaking.closedWithin(2000, got));
    // a second stop is a no-op
    CHECK(server.listener->stop(1000));
}

TEST(fix_tls_peer_close)
{
    Material m;
    Server server(listenerSettings(), fix::FixTransportMode::TLS, m.tls);
    TlsClient client(TLS1_3_VERSION, TLS1_3_VERSION);
    CHECK(!client.connect(server.port()));
    CHECK(server.consumer.waitFor([&] { return 1 == server.consumer.accepted; }, 3000));
    client.closeSocket();
    CHECK(server.consumer.waitFor([&] { return 1 == server.consumer.closes.size(); }, 3000));
    CHECK(1 == server.consumer.closes.size() && fix::CloseCause::PEER_CLOSED == server.consumer.closes[0]);
    CHECK(server.consumer.waitFor([&] { return 0 == server.listener->connections(); }, 3000));
    CHECK(server.listener->stop(3000));
}

TEST(fix_plaintext_mode_echo)
{
    {
        Server server(listenerSettings(), fix::FixTransportMode::PLAINTEXT, nullptr);
        RawClient raw(server.port());
        raw.send("hello\n");
        CHECK(server.consumer.waitFor([&] { return 1 == server.consumer.accepted; }, 3000));
        CHECK(1 == server.consumer.modes.size() && fix::FixTransportMode::PLAINTEXT == server.consumer.modes[0]);
        raw.send("close\n");
        std::string got;
        CHECK(raw.closedWithin(3000, got));
        CHECK("hello\n" == got);
        CHECK(server.consumer.waitFor([&] { return 1 == server.consumer.closes.size(); }, 3000));
        CHECK(fix::CloseCause::LOCAL_CLOSE == server.consumer.closes[0]);
        CHECK(server.listener->stop(3000));
    }
    EchoConsumer consumer;
    std::string error;
    fix::FixListener tlsWithout(listenerSettings(), fix::FixTransportMode::TLS, nullptr, consumer);
    CHECK(!tlsWithout.bind(error) && error.find("TLS mode without TLS material") != std::string::npos);
    Material m;
    fix::FixListener plainWith(listenerSettings(), fix::FixTransportMode::PLAINTEXT, m.tls, consumer);
    CHECK(!plainWith.bind(error) && error.find("plaintext mode but was given TLS material") != std::string::npos);
}

TEST(fix_listener_bind_in_use)
{
    Material m;
    Server first(listenerSettings(), fix::FixTransportMode::TLS, m.tls);
    EchoConsumer consumer;
    fix::FixListenerSettings s = listenerSettings();
    s.host = "127.0.0.1";
    s.port = first.port();
    fix::FixListener second(s, fix::FixTransportMode::TLS, m.tls, consumer);
    std::string error;
    CHECK(!second.bind(error) && error.find("cannot listen on 127.0.0.1:" + std::to_string(first.port())) == 0);
    fix::FixListenerSettings badHost = listenerSettings();
    badHost.host = "not-an-address";
    fix::FixListener third(badHost, fix::FixTransportMode::TLS, m.tls, consumer);
    CHECK(!third.bind(error) && error.find("is not an IP address") != std::string::npos);
    CHECK(first.listener->stop(3000));
}
