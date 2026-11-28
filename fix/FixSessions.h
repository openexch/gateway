#ifndef GATEWAY_FIX_FIX_SESSIONS_H
#define GATEWAY_FIX_FIX_SESSIONS_H

#include <cstdint>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

#include "gateway/common/Crypto.h"

// FixSessions - who a FIX session is: the sessions file maps a (SenderCompID, TargetCompID) pair to one userId and the
// credential its Logon must carry. The userId of every command of the session is this one; no FIX tag names a user.
//
// FIX_SESSIONS_FILE, one entry per line (blank lines and lines starting with '#' are skipped):
//   v1:<SenderCompID>:<TargetCompID>:<userId>:sha256:<hex of SHA-256(secret)>
// SenderCompID and TargetCompID as the client sends them in 49 and 56 (56 names this gateway); each is 1 or more
// characters 0x21..0x7E without ':'. userId is a positive int64; several pairs may name one user. The hex is 64
// lowercase digits. The secret itself is never in the file: the client's Password(554) is a random secret of at least
// 32 bytes written as unpadded base64url (43 or more characters), and the file holds the SHA-256 of that text. A 256-bit
// random secret needs no slow hash; TLS protects it in transit.
//
// The file rules are the API key file's (AuthMaterial.h, one copy of the reading code): read once at boot in the same
// pass as the settings; a missing or unreadable file names the setting and the path; a malformed line is named by its
// line number, never by its content; a repeated CompID pair and a file with no entry are problems; any problem refuses
// the start (exit 78). There is no reload: a changed file takes effect at the next start. Only the format version v1
// and the credential kind sha256 exist; any other version, any other kind (ed25519 included: a later option) and any
// field count other than six are problems, never skipped.
//
// Logon check (checkLogon): the pair is looked up, then the SHA-256 of the 554 text is compared with the stored digest
// in constant time (CRYPTO_memcmp). An unknown pair is compared against a fixed digest the same way, so the pair's
// presence and the password are judged by one code path. A 554 that cannot be such a secret (not unpadded base64url, or
// fewer than 32 bytes) is refused before any lookup. Every refusal is answered by one text, LOGON_REFUSED_TEXT: the
// cause is for the log and the metrics only, never the wire (no oracle).

namespace openexchange { namespace gateway { namespace fix {

inline constexpr std::size_t FIX_SECRET_MIN_BYTES = 32;
inline constexpr const char *LOGON_REFUSED_TEXT = "logon refused";

enum class LogonRefusal : std::uint8_t
{
    NONE,
    PASSWORD_FORM, // 554 is not unpadded base64url of at least 32 bytes
    UNKNOWN_PAIR,  // the CompID pair is not in the file
    BAD_PASSWORD   // the pair is known, the secret does not match
};
const char *nameOf(LogonRefusal r) noexcept;

struct LogonCheck
{
    bool accepted = false;
    std::int64_t userId = 0;              // accepted only
    LogonRefusal cause = LogonRefusal::NONE; // log and metrics only
};

// The Text(58) of the Logout that refuses a Logon whose credential check failed: the same for every cause.
const char *logonRefusalText(const LogonCheck &check) noexcept;

class FixSessionTable
{
public:
    struct Entry
    {
        std::int64_t userId = 0;
        crypto::Digest secretSha256{};
        int line = 0; // where the file named it (for the repeated-pair problem)
    };

    // False when the pair is already present (nothing changed).
    bool add(std::string_view senderCompId, std::string_view targetCompId, Entry entry);
    const Entry *find(std::string_view senderCompId, std::string_view targetCompId) const;
    LogonCheck checkLogon(std::string_view senderCompId, std::string_view targetCompId, std::string_view password) const;
    std::size_t size() const noexcept { return m_entries.size(); }

private:
    static std::string key(std::string_view senderCompId, std::string_view targetCompId);
    std::unordered_map<std::string, Entry> m_entries;
};

// The parser alone: every problem is appended to `errors`, named "<source> line <n>: ...".
void parseFixSessions(const std::string &text, const std::string &source, FixSessionTable &out,
    std::vector<std::string> &errors);
// Reads FIX_SESSIONS_FILE at `path` and parses it.
FixSessionTable loadFixSessions(const std::string &path, std::vector<std::string> &errors);

}}}

#endif
