#ifndef GATEWAY_TESTS_MEMORY_STORE_H
#define GATEWAY_TESTS_MEMORY_STORE_H

#include <atomic>
#include <chrono>
#include <functional>
#include <map>
#include <mutex>
#include <set>
#include <string>
#include <thread>
#include <vector>

#include "gateway/common/UserStore.h"

namespace gwtest {

using namespace openexchange::gateway;

// In-memory store with switchable failure (UNAVAILABLE) and call counting.
class MemoryStore final : public UserStore
{
public:
    std::mutex mutex;
    std::map<std::int64_t, StoredUser> users;
    std::map<std::int64_t, std::set<std::int32_t>> openFunding;
    std::map<std::int64_t, std::set<std::int32_t>> sentFunding;
    std::atomic<bool> full{ false }; // no user id is left
    std::optional<UserIdRange> ids;
    std::int64_t nextId = 100000;
    std::vector<std::int64_t> returned; // ids of refused registrations, handed out first
    std::atomic<bool> down{ false };
    std::atomic<bool> takeFails{ false }; // the open deposits cannot be taken
    std::atomic<int> calls{ 0 };
    std::atomic<int> tokenDelayMs{ 0 }; // a slow token lookup (a PG round trip under load)
    std::function<void()> afterTokenRead; // runs between the read of a token and its answer (set before use)

    StoreStatus reserveUserId(int, const std::string &username, std::int64_t &userId) override
    {
        calls++;
        if (down)
        {
            return StoreStatus::UNAVAILABLE;
        }
        std::lock_guard<std::mutex> lock(mutex);
        for (const auto &[id, u] : users)
        {
            if (u.username == username)
            {
                return StoreStatus::CONFLICT;
            }
        }
        if (full)
        {
            return StoreStatus::NO_ID_LEFT;
        }
        if (!returned.empty())
        {
            userId = returned.back();
            returned.pop_back();
            return StoreStatus::OK;
        }
        userId = nextId++;
        return StoreStatus::OK;
    }
    StoreStatus noteFunding(int, std::int64_t userId, std::int32_t assetId, FundingNote note) override
    {
        std::lock_guard<std::mutex> lock(mutex);
        move(openFunding, userId, assetId, FundingNote::OPEN == note);
        move(sentFunding, userId, assetId, FundingNote::SENT == note);
        return StoreStatus::OK;
    }
    StoreStatus takeOpenFunding(int, std::int64_t userId, const std::vector<std::int32_t> &wanted,
        std::vector<std::int32_t> &taken) override
    {
        if (takeFails)
        {
            taken.clear();
            return StoreStatus::UNAVAILABLE;
        }
        std::lock_guard<std::mutex> lock(mutex);
        taken.clear();
        for (const std::int32_t assetId : wanted)
        {
            if (openFunding.count(userId) > 0 && openFunding[userId].count(assetId) > 0)
            {
                taken.push_back(assetId);
                move(openFunding, userId, assetId, false);
                move(sentFunding, userId, assetId, true);
            }
        }
        return StoreStatus::OK;
    }
    static void move(std::map<std::int64_t, std::set<std::int32_t>> &in, std::int64_t userId, std::int32_t assetId, bool there)
    {
        if (there)
        {
            in[userId].insert(assetId);
        }
        else if (in.count(userId) > 0 && in[userId].erase(assetId) > 0 && in[userId].empty())
        {
            in.erase(userId);
        }
    }
    std::optional<UserIdRange> userIds() const override { return ids; }
    void returnUserId(std::int64_t userId) override
    {
        std::lock_guard<std::mutex> lock(mutex);
        returned.push_back(userId);
    }
    StoreStatus insertUser(int, std::int64_t userId, const std::string &username, const std::string &passwordHash,
        const std::string &tokenHash) override
    {
        calls++;
        if (down)
        {
            return StoreStatus::UNAVAILABLE;
        }
        std::lock_guard<std::mutex> lock(mutex);
        for (const auto &[id, u] : users)
        {
            if (u.username == username || id == userId)
            {
                return StoreStatus::CONFLICT;
            }
        }
        users[userId] = StoredUser{ userId, username, passwordHash, tokenHash, false };
        return StoreStatus::OK;
    }
    StoreStatus findByUsername(int, const std::string &username, StoredUser &out) override
    {
        calls++;
        if (down)
        {
            return StoreStatus::UNAVAILABLE;
        }
        std::lock_guard<std::mutex> lock(mutex);
        for (const auto &[id, u] : users)
        {
            if (u.username == username)
            {
                out = u;
                out.openFunding = openFunding.count(id) > 0;
                return StoreStatus::OK;
            }
        }
        return StoreStatus::NOT_FOUND;
    }
    StoreStatus findByToken(int, const std::string &tokenHash, StoredUser &out) override
    {
        calls++;
        if (down)
        {
            return StoreStatus::UNAVAILABLE;
        }
        StoreStatus st = StoreStatus::NOT_FOUND;
        {
            std::lock_guard<std::mutex> lock(mutex);
            for (const auto &[id, u] : users)
            {
                if (u.tokenHash && *u.tokenHash == tokenHash)
                {
                    out = u;
                    st = StoreStatus::OK;
                    break;
                }
            }
        }
        if (afterTokenRead)
        {
            afterTokenRead();
        }
        // the answer was read; it reaches the caller this much later (a round trip under load)
        if (tokenDelayMs > 0)
        {
            std::this_thread::sleep_for(std::chrono::milliseconds(tokenDelayMs.load()));
        }
        return st;
    }
    StoreStatus setToken(int, std::int64_t userId, const std::string &tokenHash) override
    {
        calls++;
        if (down)
        {
            return StoreStatus::UNAVAILABLE;
        }
        std::lock_guard<std::mutex> lock(mutex);
        auto it = users.find(userId);
        if (it == users.end())
        {
            return StoreStatus::NOT_FOUND;
        }
        it->second.tokenHash = tokenHash;
        return StoreStatus::OK;
    }
    StoreStatus clearToken(int, std::int64_t userId, const std::string &tokenHash) override
    {
        calls++;
        if (down)
        {
            return StoreStatus::UNAVAILABLE;
        }
        std::lock_guard<std::mutex> lock(mutex);
        auto it = users.find(userId);
        if (it == users.end() || !it->second.tokenHash || *it->second.tokenHash != tokenHash)
        {
            return StoreStatus::NOT_FOUND;
        }
        it->second.tokenHash.reset();
        return StoreStatus::OK;
    }
    std::string state() const override { return down ? "down" : "ready"; }
};

}

#endif
