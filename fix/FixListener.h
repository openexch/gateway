#ifndef GATEWAY_FIX_FIX_LISTENER_H
#define GATEWAY_FIX_FIX_LISTENER_H

#include <atomic>
#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <string_view>

#include <boost/asio/any_io_executor.hpp>
#include <boost/asio/ip/address.hpp>

#include "FixTransport.h"

// FixListener - the FIX order-entry listener: TCP accept, the TLS handshake in the gateway process (or nothing, in
// the development plaintext mode), then a byte stream handed to the session layer. It knows nothing about FIX.
//
// I/O model (the HTTP listener's): one Asio reactor run by `ioThreads` threads (<prefix>-io-<n>); one strand per
// connection, which owns the socket, the TLS state, the write queue and every callback of that connection. Nothing
// here waits on the core: the session layer hands commands to the duty thread through DutyBridge and gets its answers
// back on the connection's strand through FixStream::post.
//
// Per connection, in order:
//   accept      a connection above `maxConnections` (counted from accept, handshakes included) is closed at once and
//               counted (refusedConnections); the consumer never sees it.
//   handshake   TLS mode: the server handshake must finish inside `handshakeTimeoutMs` from accept; a silent or slow
//               client is closed (handshakeTimeouts), a failed handshake (a version below the floor, plaintext sent to
//               the TLS port, any other TLS failure) is closed (handshakeFailures). Neither reaches the consumer.
//               Plaintext mode: no handshake.
//   accepted    FixStreamConsumer::onAccepted on the connection's strand; the handler it returns gets every byte read
//               (onBytes, in order, on the strand) and then exactly one onClosed. A null handler closes the connection.
//   writes      FixStream::write queues bytes; they go out in order, one write at a time. queuedBytes() counts the
//               bytes queued and not yet written to the socket: the session layer bounds it (slow consumer).
//   close       FixStream::close: no more reads or onBytes; the queued writes go out, then (TLS) close_notify, bounded
//               by `closeTimeoutMs`, then the socket closes. FixStream::abort: the socket closes now, queued bytes are
//               dropped.
// stop(boundMs): the listener stops accepting, every open connection is closed at once (its handler gets
// onClosed(LISTENER_STOPPED)), and the I/O threads are joined inside the bound. A graceful end of the FIX sessions
// (Logout first) is the session layer's, before it calls stop.

namespace openexchange { namespace gateway { namespace fix {

struct TlsMaterial;

enum class CloseCause : std::uint8_t
{
    PEER_CLOSED,     // the client closed (EOF, close_notify, or the connection was reset)
    READ_FAILED,     // a read error other than the client's close
    WRITE_FAILED,    // a write error
    LOCAL_CLOSE,     // FixStream::close finished
    LOCAL_ABORT,     // FixStream::abort
    LISTENER_STOPPED // FixListener::stop
};
const char *nameOf(CloseCause c) noexcept;

// One accepted connection after its handshake. Every method may be called from any thread: a call off the
// connection's strand is posted to it. Calls after the close are ignored.
class FixStream
{
public:
    virtual ~FixStream() = default;
    virtual std::uint64_t id() const noexcept = 0;
    virtual FixTransportMode mode() const noexcept = 0;
    virtual const boost::asio::ip::address &peer() const noexcept = 0;
    virtual std::int64_t acceptedMs() const noexcept = 0; // steady clock, ms: when the TCP connection was accepted
    virtual void write(std::string bytes) = 0;
    virtual std::size_t queuedBytes() const noexcept = 0;
    virtual std::size_t queuedWrites() const noexcept = 0;
    virtual void close() = 0;
    virtual void abort() = 0;
    // Runs `work` on the connection's strand; dropped when the connection is already closed.
    virtual void post(std::function<void()> work) = 0;
    // The connection's strand, for the session layer's timers.
    virtual boost::asio::any_io_executor executor() = 0;
    virtual bool onStrand() const noexcept = 0;
};

// Implemented by the session layer, one per connection. Called on the connection's strand only.
class FixStreamHandler
{
public:
    virtual ~FixStreamHandler() = default;
    // The bytes are valid during the call only.
    virtual void onBytes(std::string_view bytes) = 0;
    // Exactly once; no call follows it.
    virtual void onClosed(CloseCause cause) = 0;
};

class FixStreamConsumer
{
public:
    virtual ~FixStreamConsumer() = default;
    // On the connection's strand, after the handshake. Null: the connection is closed.
    virtual std::shared_ptr<FixStreamHandler> onAccepted(std::shared_ptr<FixStream> stream) = 0;
};

struct FixListenerSettings
{
    std::string host = "127.0.0.1";
    std::uint16_t port = 0;
    int ioThreads = 2;
    std::int64_t maxConnections = 1000;
    std::int64_t handshakeTimeoutMs = 5000;
    std::int64_t closeTimeoutMs = 1000;
    std::size_t readChunkBytes = 16'384;
    std::string threadPrefix = "fx";
};

class FixListener
{
public:
    // `material` is required in TLS mode and must be null in plaintext mode (bind refuses otherwise).
    FixListener(FixListenerSettings settings, FixTransportMode mode, std::shared_ptr<TlsMaterial> material,
        FixStreamConsumer &consumer);
    ~FixListener();
    FixListener(const FixListener &) = delete;
    FixListener &operator=(const FixListener &) = delete;

    // Bind and listen (port 0 = ephemeral). False with `error` (the caller exits 78).
    bool bind(std::string &error);
    std::uint16_t boundPort() const noexcept { return m_port; }
    void start();
    // Closes the listener and every connection, joins the I/O threads inside `boundMs`; false when that did not finish.
    bool stop(std::int64_t boundMs);

    FixTransportMode mode() const noexcept { return m_mode; }
    bool accepting() const noexcept;
    std::int64_t connections() const noexcept;
    std::uint64_t acceptedConnections() const noexcept;
    std::uint64_t refusedConnections() const noexcept;
    std::uint64_t handshakeFailures() const noexcept;
    std::uint64_t handshakeTimeouts() const noexcept;

    struct Impl;

private:
    FixTransportMode m_mode;
    std::unique_ptr<Impl> m_impl;
    std::uint16_t m_port = 0;
};

}}}

#endif
