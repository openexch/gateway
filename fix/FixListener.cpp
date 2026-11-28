#include "FixListener.h"

#include <pthread.h>

#include <chrono>
#include <condition_variable>
#include <cstdio>
#include <deque>
#include <mutex>
#include <thread>
#include <type_traits>
#include <unordered_map>
#include <vector>

#include <boost/asio/io_context.hpp>
#include <boost/asio/ip/tcp.hpp>
#include <boost/asio/post.hpp>
#include <boost/asio/ssl/error.hpp>
#include <boost/asio/ssl/stream.hpp>
#include <boost/asio/steady_timer.hpp>
#include <boost/asio/strand.hpp>
#include <boost/asio/write.hpp>

#include "TlsMaterial.h"

namespace openexchange { namespace gateway { namespace fix {

namespace net = boost::asio;
namespace ssl = boost::asio::ssl;
using tcp = net::ip::tcp;
using Strand = net::strand<net::io_context::executor_type>;

namespace {

std::int64_t steadyMs()
{
    return std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now().time_since_epoch())
        .count();
}

bool peerClosed(const boost::system::error_code &ec)
{
    return ec == net::error::eof || ec == ssl::error::stream_truncated || ec == net::error::connection_reset ||
        ec == net::error::broken_pipe || ec == net::error::connection_aborted;
}

class ConnectionBase : public FixStream, public std::enable_shared_from_this<ConnectionBase>
{
public:
    virtual void begin() = 0;
    virtual void stopByListener() = 0;
};

}

struct FixListener::Impl
{
    Impl(FixListenerSettings s, FixTransportMode m, std::shared_ptr<TlsMaterial> tls, FixStreamConsumer &c) :
        settings(std::move(s)), mode(m), material(std::move(tls)), consumer(c), acceptorStrand(net::make_strand(ioc)),
        acceptor(acceptorStrand)
    {
    }

    void accept();
    void finished(std::uint64_t id)
    {
        {
            std::lock_guard<std::mutex> lock(liveMutex);
            live.erase(id);
            connections.fetch_sub(1, std::memory_order_relaxed);
        }
        liveCv.notify_all();
    }

    // declared first, destroyed last: a connection's last callbacks may still count here while the reactor goes away
    std::atomic<bool> accepting{ false };
    std::atomic<std::int64_t> connections{ 0 };
    std::atomic<std::uint64_t> accepted{ 0 };
    std::atomic<std::uint64_t> refused{ 0 };
    std::atomic<std::uint64_t> handshakeFailures{ 0 };
    std::atomic<std::uint64_t> handshakeTimeouts{ 0 };
    std::atomic<std::uint64_t> nextId{ 1 };
    std::mutex liveMutex;
    std::condition_variable liveCv;
    std::unordered_map<std::uint64_t, std::weak_ptr<ConnectionBase>> live;
    std::mutex threadsMutex;
    std::condition_variable threadsCv;
    int running = 0;
    std::vector<std::thread> threads;
    bool stopped = false;

    FixListenerSettings settings;
    FixTransportMode mode;
    std::shared_ptr<TlsMaterial> material;
    FixStreamConsumer &consumer;
    net::io_context ioc;
    Strand acceptorStrand;
    tcp::acceptor acceptor;
};

namespace {

template<bool TLS>
class Connection final : public ConnectionBase
{
public:
    using Stream = std::conditional_t<TLS, ssl::stream<tcp::socket>, tcp::socket>;

    Connection(FixListener::Impl &impl, Strand strand, tcp::socket socket, std::uint64_t id) :
        m_impl(impl), m_strand(std::move(strand)), m_stream(makeStream(impl, std::move(socket))), m_timer(m_strand),
        m_id(id), m_acceptedMs(steadyMs()), m_readBuffer(impl.settings.readChunkBytes < 1 ? 1 : impl.settings.readChunkBytes)
    {
        boost::system::error_code ec;
        const tcp::endpoint endpoint = socket_().remote_endpoint(ec);
        if (!ec)
        {
            m_peer = endpoint.address();
        }
    }

    // ---- FixStream
    std::uint64_t id() const noexcept override { return m_id; }
    FixTransportMode mode() const noexcept override { return TLS ? FixTransportMode::TLS : FixTransportMode::PLAINTEXT; }
    const net::ip::address &peer() const noexcept override { return m_peer; }
    std::int64_t acceptedMs() const noexcept override { return m_acceptedMs; }
    std::size_t queuedBytes() const noexcept override { return m_queuedBytes.load(std::memory_order_acquire); }
    std::size_t queuedWrites() const noexcept override { return m_queuedWrites.load(std::memory_order_acquire); }
    bool onStrand() const noexcept override { return m_strand.running_in_this_thread(); }
    net::any_io_executor executor() override { return m_strand; }

    void write(std::string bytes) override
    {
        if (!onStrand())
        {
            net::post(m_strand, [self = self(), b = std::move(bytes)]() mutable { self->writeOnStrand(std::move(b)); });
            return;
        }
        writeOnStrand(std::move(bytes));
    }

    void close() override
    {
        if (!onStrand())
        {
            net::post(m_strand, [self = self()] { self->closeOnStrand(); });
            return;
        }
        closeOnStrand();
    }

    void abort() override
    {
        if (!onStrand())
        {
            net::post(m_strand, [self = self()] { self->finish(CloseCause::LOCAL_ABORT); });
            return;
        }
        finish(CloseCause::LOCAL_ABORT);
    }

    void post(std::function<void()> work) override
    {
        net::post(m_strand, [self = self(), work = std::move(work)] {
            if (!self->m_finished)
            {
                work();
            }
        });
    }

    // ---- listener side
    void begin() override
    {
        net::post(m_strand, [self = self()] { self->beginOnStrand(); });
    }

    void stopByListener() override
    {
        net::post(m_strand, [self = self()] { self->finish(CloseCause::LISTENER_STOPPED); });
    }

private:
    static Stream makeStream(FixListener::Impl &impl, tcp::socket socket)
    {
        if constexpr (TLS)
        {
            return Stream(std::move(socket), impl.material->context);
        }
        else
        {
            (void)impl;
            return Stream(std::move(socket));
        }
    }

    tcp::socket &socket_()
    {
        if constexpr (TLS)
        {
            return m_stream.next_layer();
        }
        else
        {
            return m_stream;
        }
    }

    std::shared_ptr<Connection> self()
    {
        return std::static_pointer_cast<Connection>(shared_from_this());
    }

    void beginOnStrand()
    {
        if (m_finished)
        {
            return;
        }
        if constexpr (TLS)
        {
#ifndef GW_NC_FIX_NO_HANDSHAKE_TIMEOUT
            m_timer.expires_after(std::chrono::milliseconds(m_impl.settings.handshakeTimeoutMs));
            m_timer.async_wait([self = self()](const boost::system::error_code &ec) {
                if (ec || self->m_finished || self->m_handshakeDone)
                {
                    return;
                }
                self->m_impl.handshakeTimeouts.fetch_add(1, std::memory_order_relaxed);
                self->finish(CloseCause::LOCAL_ABORT);
            });
#endif
            m_stream.async_handshake(ssl::stream_base::server, [self = self()](const boost::system::error_code &ec) {
                if (self->m_finished)
                {
                    return;
                }
                if (ec)
                {
                    self->m_impl.handshakeFailures.fetch_add(1, std::memory_order_relaxed);
                    self->finish(CloseCause::LOCAL_ABORT);
                    return;
                }
                self->m_handshakeDone = true;
                self->m_timer.cancel();
                self->handOver();
            });
        }
        else
        {
            m_handshakeDone = true;
            handOver();
        }
    }

    void handOver()
    {
        std::shared_ptr<FixStreamHandler> handler = m_impl.consumer.onAccepted(shared_from_this());
        if (!handler)
        {
            finish(CloseCause::LOCAL_ABORT);
            return;
        }
        // set even when onAccepted already closed the stream: the close job (queued behind this one) delivers onClosed
        m_handler = std::move(handler);
        if (!m_finished && !m_closing)
        {
            read();
        }
    }

    void read()
    {
        m_readInFlight = true;
        m_stream.async_read_some(net::buffer(m_readBuffer),
            [self = self()](const boost::system::error_code &ec, std::size_t n) { self->onRead(ec, n); });
    }

    void onRead(const boost::system::error_code &ec, std::size_t n)
    {
        m_readInFlight = false;
        if (m_finished)
        {
            return;
        }
        if (m_closing)
        {
            // bytes after a local close are not delivered; a shutdown waiting for this read starts now
            if (m_shutdownStarted)
            {
                startShutdown();
            }
            return;
        }
        if (n > 0 && m_handler)
        {
            const std::shared_ptr<FixStreamHandler> handler = m_handler; // alive through the call
            handler->onBytes(std::string_view(m_readBuffer.data(), n));
            if (m_finished || m_closing)
            {
                return;
            }
        }
        if (ec)
        {
            finish(peerClosed(ec) ? CloseCause::PEER_CLOSED : CloseCause::READ_FAILED);
            return;
        }
        read();
    }

    void writeOnStrand(std::string bytes)
    {
        if (m_finished || m_closing || bytes.empty())
        {
            return;
        }
        m_queuedBytes.fetch_add(bytes.size(), std::memory_order_acq_rel);
        m_queuedWrites.fetch_add(1, std::memory_order_acq_rel);
        m_queue.push_back(std::move(bytes));
        if (!m_writeInFlight)
        {
            writeNext();
        }
    }

    void writeNext()
    {
        m_writeInFlight = true;
        net::async_write(m_stream, net::buffer(m_queue.front()),
            [self = self()](const boost::system::error_code &ec, std::size_t) { self->onWritten(ec); });
    }

    void onWritten(const boost::system::error_code &ec)
    {
        m_writeInFlight = false;
        if (m_finished)
        {
            return;
        }
        if (ec)
        {
            finish(peerClosed(ec) ? CloseCause::PEER_CLOSED : CloseCause::WRITE_FAILED);
            return;
        }
        m_queuedBytes.fetch_sub(m_queue.front().size(), std::memory_order_acq_rel);
        m_queuedWrites.fetch_sub(1, std::memory_order_acq_rel);
        m_queue.pop_front();
        if (!m_queue.empty())
        {
            writeNext();
            return;
        }
        maybeShutdown();
    }

    void closeOnStrand()
    {
        if (m_finished || m_closing)
        {
            return;
        }
        m_closing = true;
        maybeShutdown();
    }

    void maybeShutdown()
    {
        if (!m_closing || m_shutdownStarted || m_writeInFlight || !m_queue.empty())
        {
            return;
        }
        m_shutdownStarted = true;
        m_timer.cancel();
        m_timer.expires_after(std::chrono::milliseconds(m_impl.settings.closeTimeoutMs));
        m_timer.async_wait([self = self()](const boost::system::error_code &ec) {
            if (!ec)
            {
                self->finish(CloseCause::LOCAL_CLOSE);
            }
        });
        if (m_readInFlight)
        {
            // the read in flight ends with operation_aborted; its handler starts the shutdown
            boost::system::error_code ignored;
            socket_().cancel(ignored);
            return;
        }
        startShutdown();
    }

    void startShutdown()
    {
        if (m_finished)
        {
            return;
        }
        if constexpr (TLS)
        {
            m_stream.async_shutdown([self = self()](const boost::system::error_code &) {
                self->finish(CloseCause::LOCAL_CLOSE);
            });
        }
        else
        {
            boost::system::error_code ignored;
            m_stream.shutdown(tcp::socket::shutdown_send, ignored);
            finish(CloseCause::LOCAL_CLOSE);
        }
    }

    void finish(CloseCause cause)
    {
        if (m_finished)
        {
            return;
        }
        m_finished = true;
        m_timer.cancel();
        boost::system::error_code ignored;
        socket_().close(ignored);
        m_queue.clear();
        m_queuedBytes.store(0, std::memory_order_release);
        m_queuedWrites.store(0, std::memory_order_release);
        // delivered as its own strand job, so a close the handler starts never calls it back inside its own callback
        net::post(m_strand, [self = self(), cause] {
            const std::shared_ptr<FixStreamHandler> handler = std::move(self->m_handler);
            self->m_handler.reset();
            if (handler)
            {
                handler->onClosed(cause);
            }
            self->m_impl.finished(self->m_id);
        });
    }

    FixListener::Impl &m_impl;
    Strand m_strand;
    Stream m_stream;
    net::steady_timer m_timer;
    std::uint64_t m_id;
    std::int64_t m_acceptedMs;
    net::ip::address m_peer;
    std::vector<char> m_readBuffer;
    std::deque<std::string> m_queue;
    std::atomic<std::size_t> m_queuedBytes{ 0 };
    std::atomic<std::size_t> m_queuedWrites{ 0 };
    std::shared_ptr<FixStreamHandler> m_handler;
    bool m_handshakeDone = false;
    bool m_readInFlight = false;
    bool m_writeInFlight = false;
    bool m_closing = false;
    bool m_shutdownStarted = false;
    bool m_finished = false;
};

}

const char *nameOf(CloseCause c) noexcept
{
    switch (c)
    {
    case CloseCause::PEER_CLOSED:
        return "PEER_CLOSED";
    case CloseCause::READ_FAILED:
        return "READ_FAILED";
    case CloseCause::WRITE_FAILED:
        return "WRITE_FAILED";
    case CloseCause::LOCAL_CLOSE:
        return "LOCAL_CLOSE";
    case CloseCause::LOCAL_ABORT:
        return "LOCAL_ABORT";
    case CloseCause::LISTENER_STOPPED:
        return "LISTENER_STOPPED";
    }
    return "UNKNOWN";
}

void FixListener::Impl::accept()
{
    Strand strand = net::make_strand(ioc);
    acceptor.async_accept(strand, [this, strand](const boost::system::error_code &ec, tcp::socket socket) {
        if (ec)
        {
            if (ec == net::error::operation_aborted || !acceptor.is_open())
            {
                return;
            }
            accept();
            return;
        }
        if (!accepting.load(std::memory_order_acquire))
        {
            boost::system::error_code ignored;
            socket.close(ignored);
            return;
        }
        std::shared_ptr<ConnectionBase> connection;
        {
            std::lock_guard<std::mutex> lock(liveMutex);
            if (connections.load(std::memory_order_relaxed) >= settings.maxConnections)
            {
                refused.fetch_add(1, std::memory_order_relaxed);
                boost::system::error_code ignored;
                socket.close(ignored);
            }
            else
            {
                const std::uint64_t id = nextId.fetch_add(1, std::memory_order_relaxed);
                if (FixTransportMode::TLS == mode)
                {
                    connection = std::make_shared<Connection<true>>(*this, strand, std::move(socket), id);
                }
                else
                {
                    connection = std::make_shared<Connection<false>>(*this, strand, std::move(socket), id);
                }
                connections.fetch_add(1, std::memory_order_relaxed);
                accepted.fetch_add(1, std::memory_order_relaxed);
                live.emplace(id, connection);
            }
        }
        if (connection)
        {
            connection->begin();
        }
        accept();
    });
}

FixListener::FixListener(FixListenerSettings settings, FixTransportMode mode, std::shared_ptr<TlsMaterial> material,
    FixStreamConsumer &consumer) :
    m_mode(mode), m_impl(std::make_unique<Impl>(std::move(settings), mode, std::move(material), consumer))
{
}

FixListener::~FixListener()
{
    stop(2000);
}

bool FixListener::bind(std::string &error)
{
    if (FixTransportMode::TLS == m_mode && !m_impl->material)
    {
        error = "the FIX listener is in TLS mode without TLS material";
        return false;
    }
    if (FixTransportMode::PLAINTEXT == m_mode && m_impl->material)
    {
        error = "the FIX listener is in plaintext mode but was given TLS material";
        return false;
    }
    boost::system::error_code ec;
    const net::ip::address address =
        net::ip::make_address("localhost" == m_impl->settings.host ? "127.0.0.1" : m_impl->settings.host, ec);
    if (ec)
    {
        error = "'" + m_impl->settings.host + "' is not an IP address";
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
    m_port = m_impl->acceptor.local_endpoint().port();
    return true;
}

void FixListener::start()
{
    m_impl->accepting.store(true, std::memory_order_release);
    net::post(m_impl->acceptorStrand, [impl = m_impl.get()] { impl->accept(); });
    std::lock_guard<std::mutex> lock(m_impl->threadsMutex);
    for (int i = 0; i < m_impl->settings.ioThreads; ++i)
    {
        m_impl->running++;
        m_impl->threads.emplace_back([impl = m_impl.get(), i] {
            char name[16];
            std::snprintf(name, sizeof(name), "%s-io-%d", impl->settings.threadPrefix.c_str(), i);
            pthread_setname_np(pthread_self(), name);
            impl->ioc.run();
            std::lock_guard<std::mutex> l(impl->threadsMutex);
            impl->running--;
            impl->threadsCv.notify_all();
        });
    }
}

bool FixListener::stop(std::int64_t boundMs)
{
    Impl &impl = *m_impl;
    {
        std::lock_guard<std::mutex> lock(impl.threadsMutex);
        if (impl.stopped)
        {
            return 0 == impl.running;
        }
        impl.stopped = true;
    }
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(boundMs);
    impl.accepting.store(false, std::memory_order_release);
    net::post(impl.acceptorStrand, [&impl] {
        boost::system::error_code ignored;
        impl.acceptor.close(ignored);
    });
    std::vector<std::shared_ptr<ConnectionBase>> open;
    {
        std::lock_guard<std::mutex> lock(impl.liveMutex);
        for (const auto &[id, weak] : impl.live)
        {
            if (std::shared_ptr<ConnectionBase> c = weak.lock())
            {
                open.push_back(std::move(c));
            }
        }
    }
    for (const std::shared_ptr<ConnectionBase> &c : open)
    {
        c->stopByListener();
    }
    open.clear();
    bool closedAll = true;
    {
        std::unique_lock<std::mutex> lock(impl.liveMutex);
        bool threadsRunning = false;
        {
            std::lock_guard<std::mutex> t(impl.threadsMutex);
            threadsRunning = impl.running > 0;
        }
        if (threadsRunning)
        {
            closedAll = impl.liveCv.wait_until(lock, deadline,
                [&impl] { return 0 == impl.connections.load(std::memory_order_relaxed); });
        }
    }
    impl.ioc.stop();
    std::vector<std::thread> threads;
    {
        std::unique_lock<std::mutex> lock(impl.threadsMutex);
        threads.swap(impl.threads);
        if (!impl.threadsCv.wait_until(lock, deadline, [&impl] { return 0 == impl.running; }))
        {
            for (std::thread &t : threads)
            {
                t.detach();
            }
            return false;
        }
    }
    for (std::thread &t : threads)
    {
        t.join();
    }
    return closedAll;
}

bool FixListener::accepting() const noexcept
{
    return m_impl->accepting.load(std::memory_order_acquire);
}
std::int64_t FixListener::connections() const noexcept
{
    return m_impl->connections.load(std::memory_order_relaxed);
}
std::uint64_t FixListener::acceptedConnections() const noexcept
{
    return m_impl->accepted.load(std::memory_order_relaxed);
}
std::uint64_t FixListener::refusedConnections() const noexcept
{
    return m_impl->refused.load(std::memory_order_relaxed);
}
std::uint64_t FixListener::handshakeFailures() const noexcept
{
    return m_impl->handshakeFailures.load(std::memory_order_relaxed);
}
std::uint64_t FixListener::handshakeTimeouts() const noexcept
{
    return m_impl->handshakeTimeouts.load(std::memory_order_relaxed);
}

}}}
