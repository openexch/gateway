#ifndef GATEWAY_COMMON_DELAYED_CALLS_H
#define GATEWAY_COMMON_DELAYED_CALLS_H

#include <pthread.h>

#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <functional>
#include <map>
#include <mutex>
#include <thread>

namespace openexchange { namespace gateway {

// Runs a call after a pause, on one thread of its own that starts with the first call. The calls are short: they hand
// their work to a pool. Bounded; what is still waiting at stop() never runs.
class DelayedCalls
{
public:
    explicit DelayedCalls(const char *name, std::size_t limit = 4096) : m_name(name), m_limit(limit) {}
    ~DelayedCalls() { stop(); }
    DelayedCalls(const DelayedCalls &) = delete;
    DelayedCalls &operator=(const DelayedCalls &) = delete;

    // False when it is full or stopped: the call will not run.
    bool after(std::int64_t ms, std::function<void()> call)
    {
        std::lock_guard<std::mutex> lock(m_mutex);
        if (m_stop || m_calls.size() >= m_limit)
        {
            return false;
        }
        m_calls.emplace(std::chrono::steady_clock::now() + std::chrono::milliseconds(ms), std::move(call));
        if (!m_thread.joinable())
        {
            m_thread = std::thread([this] { run(); });
        }
        m_wake.notify_all();
        return true;
    }

    void stop()
    {
        {
            std::lock_guard<std::mutex> lock(m_mutex);
            m_stop = true;
            m_wake.notify_all();
        }
        if (m_thread.joinable())
        {
            m_thread.join();
        }
    }

private:
    void run()
    {
        pthread_setname_np(pthread_self(), m_name);
        std::unique_lock<std::mutex> lock(m_mutex);
        while (!m_stop)
        {
            if (m_calls.empty())
            {
                m_wake.wait(lock);
                continue;
            }
            const auto due = m_calls.begin()->first;
            if (std::chrono::steady_clock::now() < due)
            {
                m_wake.wait_until(lock, due);
                continue;
            }
            const std::function<void()> call = std::move(m_calls.begin()->second);
            m_calls.erase(m_calls.begin());
            lock.unlock();
            call();
            lock.lock();
        }
    }

    const char *const m_name;
    const std::size_t m_limit;
    std::mutex m_mutex;
    std::condition_variable m_wake;
    std::multimap<std::chrono::steady_clock::time_point, std::function<void()>> m_calls;
    bool m_stop = false;
    std::thread m_thread;
};

}}

#endif
