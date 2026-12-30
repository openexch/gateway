#ifndef GATEWAY_COMMON_USER_STORE_H
#define GATEWAY_COMMON_USER_STORE_H

#include <algorithm>
#include <cstdint>
#include <optional>
#include <string>
#include <vector>

// UserStore - the demo users table (db/migration/V001__users.sql) as the auth layer needs it. Every call is
// synchronous and runs on a store worker thread (WorkPool gw-pg-auth, the index is `worker`): never an I/O thread,
// never the duty thread. Token values never reach the store: only their SHA-256 (32 raw bytes).
// UNAVAILABLE covers every backend failure (no connection, a timeout, a missing or mismatched schema); the caller
// answers 503, never 400 or 401.

namespace openexchange { namespace gateway {

enum class StoreStatus : std::uint8_t
{
    OK,
    NOT_FOUND,
    CONFLICT,    // the username is taken (or a unique key collided)
    NO_ID_LEFT,  // reserveUserId: every id of the range is given out
    UNAVAILABLE
};
const char *nameOf(StoreStatus s) noexcept;

// What a user's row says of one registration deposit. NONE: settled, or never noted.
enum class FundingNote : std::uint8_t { NONE, OPEN, SENT };

struct StoredUser
{
    std::int64_t userId = 0;
    std::string username;
    std::string passwordHash;
    std::optional<std::string> tokenHash; // 32 raw bytes, absent after logout
    bool pending = false; // a registration nobody was told of (UserRecorder.h); findByUsername only
    bool openFunding = false; // a registration deposit is still to be made; findByUsername only
};

// The ids new users get: `last` is the highest one given out, 0 before the first.
struct UserIdRange
{
    std::int64_t first = 0;
    std::int64_t end = 0; // the highest one there is
    std::int64_t last = 0;

    std::int64_t left() const noexcept { return end - std::max(last, first - 1); }
    int usedPercent() const noexcept
    {
        const std::int64_t all = end - first + 1;
        return all <= 0 ? 0 : static_cast<int>((all - left()) * 100 / all);
    }
};
inline constexpr int USER_IDS_WARN_PERCENT = 80;

class UserStore
{
public:
    virtual ~UserStore() = default;
    // The next userId for a new account, or CONFLICT when the username is taken (no id is consumed then).
    virtual StoreStatus reserveUserId(int worker, const std::string &username, std::int64_t &userId) = 0;
    // Gives back an id reserveUserId returned when the registration is refused before its row could be written: the next
    // reservation takes it. Never for an id the core knows, nor after an insert whose outcome is not known. insertUser
    // gives the id back itself when the username is taken or the insert was never sent.
    virtual void returnUserId(std::int64_t userId) = 0;
    virtual StoreStatus insertUser(int worker, std::int64_t userId, const std::string &username,
        const std::string &passwordHash, const std::string &tokenHash) = 0;
    virtual StoreStatus findByUsername(int worker, const std::string &username, StoredUser &out) = 0;
    virtual StoreStatus findByToken(int worker, const std::string &tokenHash, StoredUser &out) = 0;
    // Replaces the user's token (login rotation).
    virtual StoreStatus setToken(int worker, std::int64_t userId, const std::string &tokenHash) = 0;
    // Clears the token only while it is still this one (logout); NOT_FOUND when it was already rotated or cleared.
    virtual StoreStatus clearToken(int worker, std::int64_t userId, const std::string &tokenHash) = 0;
    // Registration deposits that are not settled (V004). take moves those of `wanted` that are open to "sent" and returns
    // them: whoever got them sends each once, and only an answer that says it was not booked makes it open again.
    virtual StoreStatus takeOpenFunding(int worker, std::int64_t userId, const std::vector<std::int32_t> &wanted,
        std::vector<std::int32_t> &taken) = 0;
    virtual StoreStatus noteFunding(int worker, std::int64_t userId, std::int32_t assetId, FundingNote note) = 0;
    // How many deposits were noted as sent when this store was opened.
    virtual std::int64_t sentFundingAtStart() const { return 0; }
    // Absent while it is not known (oe-stream never reads it).
    virtual std::optional<UserIdRange> userIds() const { return std::nullopt; }
    // A short state for /health ("ready", "connecting", "schema mismatch: ...").
    virtual std::string state() const = 0;
};

}}

#endif
