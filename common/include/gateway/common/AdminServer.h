#ifndef GATEWAY_COMMON_ADMIN_SERVER_H
#define GATEWAY_COMMON_ADMIN_SERVER_H

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <optional>
#include <string>
#include <vector>

#include "cluster_tools/runtime/HttpServer.h"

// AdminServer - the admin listener of a process that also takes commands there (FrontWork::adminCommand; oe-stream).
// The other processes keep the cluster-tools runtime's HttpServer, which reads a request line and nothing else; this one
// also reads the Content-Type, a bounded body and the peer. Otherwise it is the same listener: one thread, one request
// per connection, HTTP/1.0 answers, 2 s for the whole request, IPv4, bind errors in the same words.

namespace openexchange { namespace gateway {

struct AdminRequest
{
    std::string method;
    std::string target;                    // as received: path and query
    std::vector<std::string> contentTypes; // every Content-Type, in order
    std::string body;                      // empty when bodyTooLarge
    bool bodyTooLarge = false;             // over AdminServer::MAX_BODY_BYTES: not read
    std::string peer;                      // the address of the other end
    bool peerLoopback = false;
};

// Answers a command, or nullopt: not one of its paths (the admin endpoints of Admin.h answer). Runs on the admin thread.
using AdminCommand = std::function<std::optional<cluster_tools::runtime::HttpResponse>(const AdminRequest &)>;

class AdminServer
{
public:
    static constexpr std::size_t MAX_BODY_BYTES = 1024;
    static constexpr std::uint32_t MAX_HEADER_BYTES = 8192;
    static constexpr int REQUEST_TIMEOUT_MS = 2000;

    using Handler = std::function<cluster_tools::runtime::HttpResponse(const AdminRequest &)>;

    AdminServer(Handler handler, std::string bindKey);
    ~AdminServer();
    AdminServer(const AdminServer &) = delete;
    AdminServer &operator=(const AdminServer &) = delete;

    // Bind and listen (port 0 = ephemeral). False with `error` on failure.
    bool bind(const std::string &host, std::uint16_t port, std::string &error);
    std::uint16_t boundPort() const noexcept { return m_port; }
    // The accept loop; returns after shutdown(). An exception of the handler propagates to the caller.
    void run();
    void shutdown() noexcept;
    bool finished() const noexcept { return m_finished.load(std::memory_order_acquire); }

private:
    void serve(int fd, const std::string &peer, bool peerLoopback);

    Handler m_handler;
    std::string m_bindKey;
    int m_listenFd = -1;
    std::uint16_t m_port = 0;
    std::atomic<bool> m_shutdown{ false };
    std::atomic<bool> m_finished{ false };
};

}}

#endif
