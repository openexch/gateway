#ifndef GATEWAY_TESTS_ACCEPTED_SOCKET_H
#define GATEWAY_TESTS_ACCEPTED_SOCKET_H

#include <arpa/inet.h>
#include <dirent.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/socket.h>

#include <cstdint>
#include <cstdlib>
#include <optional>

namespace gwtest {

// TCP_NODELAY of the server's end of a connection, read from the accepted socket itself: the listener runs in this
// process, so its socket is the descriptor whose peer is the client's local port. Empty when no such socket is open.
inline std::optional<bool> acceptedNoDelay(int clientFd)
{
    sockaddr_in local{};
    socklen_t length = sizeof(local);
    if (0 != ::getsockname(clientFd, reinterpret_cast<sockaddr *>(&local), &length))
    {
        return std::nullopt;
    }
    std::optional<bool> found;
    DIR *dir = ::opendir("/proc/self/fd");
    if (nullptr == dir)
    {
        return std::nullopt;
    }
    while (const dirent *e = ::readdir(dir))
    {
        const int fd = std::atoi(e->d_name);
        sockaddr_in peer{};
        length = sizeof(peer);
        if (fd <= 0 || fd == clientFd || 0 != ::getpeername(fd, reinterpret_cast<sockaddr *>(&peer), &length) ||
            AF_INET != peer.sin_family || peer.sin_port != local.sin_port)
        {
            continue;
        }
        int on = 0;
        length = sizeof(on);
        if (0 == ::getsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &on, &length))
        {
            found = 0 != on;
        }
    }
    ::closedir(dir);
    return found;
}

}

#endif
