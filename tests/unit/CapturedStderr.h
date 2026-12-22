#ifndef GATEWAY_TESTS_CAPTURED_STDERR_H
#define GATEWAY_TESTS_CAPTURED_STDERR_H

#include <sys/stat.h>
#include <unistd.h>

#include <cstdio>
#include <cstdlib>
#include <functional>
#include <string>

namespace gwtest {

// What `body` writes on stderr. `journal`: JOURNAL_STREAM names the stream, as systemd does for a unit's stderr;
// otherwise it names another inode, as a child process that inherited the variable sees it.
inline std::string capturedStderr(bool journal, const std::function<void()> &body)
{
    std::FILE *captured = std::tmpfile();
    struct stat st{};
    ::fstat(::fileno(captured), &st);
    ::setenv("JOURNAL_STREAM",
        (std::to_string(st.st_dev) + ":" + std::to_string(st.st_ino + (journal ? 0 : 1))).c_str(), 1);
    std::fflush(stderr);
    const int saved = ::dup(STDERR_FILENO);
    ::dup2(::fileno(captured), STDERR_FILENO);
    body();
    std::fflush(stderr);
    ::dup2(saved, STDERR_FILENO);
    ::close(saved);
    ::unsetenv("JOURNAL_STREAM");
    std::rewind(captured);
    std::string text(65536, '\0');
    text.resize(std::fread(text.data(), 1, text.size(), captured));
    std::fclose(captured);
    return text;
}

}

#endif
