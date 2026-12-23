#include "gateway/common/AdminServer.h"

#include <arpa/inet.h>
#include <netinet/in.h>
#include <poll.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <unistd.h>

#include <cerrno>
#include <chrono>
#include <cstring>
#include <utility>

#include <boost/asio/buffer.hpp>
#include <boost/beast/http.hpp>

namespace openexchange { namespace gateway {

namespace rt = cluster_tools::runtime;
namespace http = boost::beast::http;
using Clock = std::chrono::steady_clock;

namespace {

// Waits for bytes until the deadline and takes what is there; 0 or less: the deadline, EOF or an error.
ssize_t receive(int fd, char *into, std::size_t size, Clock::time_point deadline)
{
    for (;;)
    {
        const auto left = std::chrono::duration_cast<std::chrono::milliseconds>(deadline - Clock::now()).count();
        if (left <= 0)
        {
            return -1;
        }
        pollfd p{ fd, POLLIN, 0 };
        const int ready = ::poll(&p, 1, static_cast<int>(left));
        if (ready > 0)
        {
            return ::recv(fd, into, size, MSG_DONTWAIT);
        }
        if (0 == ready || EINTR != errno)
        {
            return -1;
        }
    }
}

}

AdminServer::AdminServer(Handler handler, std::string bindKey) :
    m_handler(std::move(handler)), m_bindKey(std::move(bindKey))
{
}

AdminServer::~AdminServer()
{
    shutdown();
    if (m_listenFd >= 0)
    {
        ::close(m_listenFd);
    }
}

bool AdminServer::bind(const std::string &host, std::uint16_t port, std::string &error)
{
    m_listenFd = ::socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
    if (m_listenFd < 0)
    {
        error = std::string("socket: ") + std::strerror(errno);
        return false;
    }
    const int one = 1;
    ::setsockopt(m_listenFd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(port);
    if (1 != ::inet_pton(AF_INET, host.c_str(), &addr.sin_addr))
    {
        error = m_bindKey + " host '" + host + "' is not an IPv4 address";
        return false;
    }
    if (0 != ::bind(m_listenFd, reinterpret_cast<sockaddr *>(&addr), sizeof(addr)))
    {
        error = "bind " + host + ":" + std::to_string(port) + ": " + std::strerror(errno);
        return false;
    }
    if (0 != ::listen(m_listenFd, 16))
    {
        error = std::string("listen: ") + std::strerror(errno);
        return false;
    }
    socklen_t len = sizeof(addr);
    ::getsockname(m_listenFd, reinterpret_cast<sockaddr *>(&addr), &len);
    m_port = ntohs(addr.sin_port);
    return true;
}

void AdminServer::run()
{
    while (!m_shutdown.load(std::memory_order_acquire))
    {
        sockaddr_in from{};
        socklen_t len = sizeof(from);
        const int fd = ::accept4(m_listenFd, reinterpret_cast<sockaddr *>(&from), &len, SOCK_CLOEXEC);
        if (fd < 0)
        {
            if (EINTR == errno && !m_shutdown.load(std::memory_order_acquire))
            {
                continue;
            }
            break; // shutdown() or a dead listener: the thread ends
        }
        char peer[INET_ADDRSTRLEN] = "?";
        ::inet_ntop(AF_INET, &from.sin_addr, peer, sizeof(peer));
        try
        {
            serve(fd, peer, AF_INET == from.sin_family && 127 == ntohl(from.sin_addr.s_addr) >> 24);
        }
        catch (...)
        {
            ::close(fd);
            m_finished.store(true, std::memory_order_release);
            throw;
        }
        ::close(fd);
    }
    m_finished.store(true, std::memory_order_release);
}

void AdminServer::shutdown() noexcept
{
    if (!m_shutdown.exchange(true) && m_listenFd >= 0)
    {
        ::shutdown(m_listenFd, SHUT_RDWR); // a blocked accept() returns
    }
}

void AdminServer::serve(int fd, const std::string &peer, bool peerLoopback)
{
    timeval tv{};
    tv.tv_sec = REQUEST_TIMEOUT_MS / 1000;
    ::setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv));
    // one deadline for the whole request: a client that trickles bytes must not hold the only admin thread
    const Clock::time_point deadline = Clock::now() + std::chrono::milliseconds(REQUEST_TIMEOUT_MS);

    http::request_parser<http::string_body> parser;
    parser.eager(true);
    parser.header_limit(MAX_HEADER_BYTES);
    parser.body_limit(MAX_BODY_BYTES);
    std::string pending;
    boost::system::error_code ec;
    while (!parser.is_done())
    {
        char chunk[4096];
        const ssize_t n = receive(fd, chunk, sizeof(chunk), deadline);
        if (n <= 0)
        {
            return; // the deadline, a reset or EOF inside the request: nothing served
        }
        pending.append(chunk, static_cast<std::size_t>(n));
        pending.erase(0, parser.put(boost::asio::buffer(pending), ec));
        if (http::error::need_more == ec)
        {
            ec = {};
        }
        if (ec)
        {
            break;
        }
    }

    rt::HttpResponse response;
    const bool tooLarge = http::error::body_limit == ec;
    if (ec && !tooLarge)
    {
        response.status = 400;
        response.body = "bad request\n";
    }
    else
    {
        const auto &message = parser.get();
        AdminRequest request;
        request.method = std::string(message.method_string());
        request.target = std::string(message.target());
        const auto types = message.equal_range(http::field::content_type);
        for (auto it = types.first; it != types.second; ++it)
        {
            request.contentTypes.emplace_back(it->value());
        }
        request.bodyTooLarge = tooLarge;
        if (!tooLarge)
        {
            request.body = message.body();
        }
        request.peer = peer;
        request.peerLoopback = peerLoopback;
        response = m_handler(request);
    }
    std::string out = "HTTP/1.0 " + std::to_string(response.status) + " " +
        std::string(http::obsolete_reason(static_cast<http::status>(response.status))) + "\r\n";
    if (204 != response.status) // 204 has no body and names none
    {
        out += "Content-Type: " + response.contentType + "\r\nContent-Length: " +
            std::to_string(response.body.size()) + "\r\n";
    }
    out += "Connection: close\r\n\r\n";
    if (204 != response.status)
    {
        out += response.body;
    }
    std::size_t sent = 0;
    while (sent < out.size())
    {
        const ssize_t n = ::send(fd, out.data() + sent, out.size() - sent, MSG_NOSIGNAL);
        if (n <= 0)
        {
            return;
        }
        sent += static_cast<std::size_t>(n);
    }
    if (ec)
    {
        // part of the request was not read: closing now would reset the connection and could lose the answer
        ::shutdown(fd, SHUT_WR);
        char rest[4096];
        while (receive(fd, rest, sizeof(rest), deadline) > 0)
        {
        }
    }
}

}}
