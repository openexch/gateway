#ifndef GATEWAY_COMMON_USER_RECORD_FILE_H
#define GATEWAY_COMMON_USER_RECORD_FILE_H

#include <array>
#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <vector>

// UserRecordFile - one append-only file of sealed user records (docs/user-record.md has the format). The writer holds
// only the certificate of the reader's key: it cannot open what it wrote.
//
// A record counts once commit() answered OK: its bytes were synced, then the committed length in the file's header was
// written and synced. Bytes behind the committed length are nobody's record; find() cuts them off. A reader (another
// process may follow the file) reads up to the committed length only.
//
// One thread. No record text reaches an error string or a log line.

namespace openexchange { namespace gateway {

// Seals text for one certificate: CMS AuthEnvelopedData (RFC 5083), AES-256-GCM, an EC key on P-256 with X9.63 key
// derivation over SHA-256.
class RecordSeal
{
public:
    // `certificate` is base64 (RFC 4648 section 4) of the DER form. Null with `error` set when it is not one, or its
    // key is not on P-256.
    static std::shared_ptr<const RecordSeal> parse(const std::string &certificate, std::string &error);
    ~RecordSeal();
    RecordSeal(const RecordSeal &) = delete;
    RecordSeal &operator=(const RecordSeal &) = delete;

    // The DER of the sealed text; empty on a failure of OpenSSL.
    std::string seal(const std::string &text) const;
    // SHA-256 of the certificate's DER, hex: which key a file is for.
    const std::string &keyId() const noexcept { return m_keyId; }

private:
    RecordSeal() = default;
    void *m_certificate = nullptr; // X509
    std::string m_keyId;
};

class UserRecordFile
{
public:
    enum class Kind : std::uint8_t
    {
        HEAD = 'H',
        USER = 'U',
        DAY = 'D'
    };
    enum class Commit : std::uint8_t
    {
        OK,
        REVERTED, // not written, and proven to be gone from the file
        BROKEN    // not known: the file is closed, find() decides from what the disk holds
    };
    // The calls that can fail on a full or dying disk, and the points a test ends the process at.
    struct Io
    {
        std::function<bool(int fd, std::uint64_t at, std::uint64_t bytes)> reserve;
        std::function<bool(int fd, const std::string &bytes, std::uint64_t at)> write;
        std::function<bool(int fd)> sync;
        std::function<bool(int fd, std::uint64_t length)> cut;
        std::function<void(const char *point)> at;
    };
    static Io systemIo();

    UserRecordFile(std::string dir, std::shared_ptr<const RecordSeal> seal, Io io = systemIo());
    ~UserRecordFile();
    UserRecordFile(const UserRecordFile &) = delete;
    UserRecordFile &operator=(const UserRecordFile &) = delete;

    // A file whose users the table must have before anybody is registered.
    struct Earlier
    {
        std::string id;
        std::uint64_t users = 0; // its USER records; of a damaged file those that can still be read, and never 0
    };
    // Opens the newest file of `genesisId` when it is whole and for this key. When it is not, no file is open after
    // true, `earlier()` says which users there were, and create() makes a new file once the table is known to have them:
    // nothing is written before, because readers follow the newest file. A damaged file is left as it is; `error` says
    // what is wrong with it. False: the disk does not answer.
    bool find(std::int64_t genesisId, std::string &error);
    bool found() const noexcept { return m_found; } // since the last close()
    bool create(std::int64_t genesisId, std::string &error);
    // The files before the open one, or before the one to be made, back to one that had every user (a DAY record says so).
    // Empty once the open file has a DAY record itself.
    const std::vector<Earlier> &earlier() const noexcept { return m_earlier; }
    bool changed() const; // files came or went since find()
    // Is the open file still the one its path names, as this process left it? Not when it was removed, replaced or
    // written over.
    bool inPlace() const;
    // Leaves the open file as it is and counts it with the earlier ones: create() makes the next one.
    void setAside();
    bool isOpen() const noexcept { return m_fd >= 0; }
    void close();

    // Takes room for `bytes` more, so that a full disk is met before anything else was done.
    bool reserve(std::uint64_t bytes, std::string &error);
    // Seals `text` and keeps it for the next commit; false when it could not be sealed (nothing is kept then).
    bool add(Kind kind, const std::string &text);
    std::uint64_t next() const noexcept { return (m_kept.empty() ? m_sequence : m_keptSequence) + 1; } // of the next add()
    void forget() { m_kept.clear(); m_keptUsers = 0; m_keptDay = false; } // what add() kept
    // Writes what add() kept, all or nothing.
    Commit commit(std::string &error);

    const std::string &id() const noexcept { return m_id; }        // 32 hex digits
    std::uint64_t records() const noexcept { return m_sequence; } // committed, without the head
    std::uint64_t users() const noexcept { return m_users; }      // of them, the USER records
    std::uint64_t length() const noexcept { return m_committed; }

private:
    using Hash = std::array<std::uint8_t, 32>;
    struct Scan
    {
        bool head = false;  // the head could be read: id, genesis and key are set
        bool whole = false; // up to the committed length
        bool day = false;
        std::string id;
        std::string genesis;
        std::string key;
        std::uint64_t committed = 0;
        std::uint64_t sequence = 0;
        std::uint64_t users = 0;
        Hash chain{};
    };

    std::string frame(Kind kind, std::uint64_t sequence, const std::string &payload, Hash &chain) const;
    // Reads a whole file. False: the disk does not answer; `error` says that, or what is damaged.
    static bool scan(int fd, Scan &out, std::string &error);
    bool list(std::vector<std::string> &names, std::string &error) const;
    bool writeCommitted(std::uint64_t length);

    std::string m_dir;
    std::shared_ptr<const RecordSeal> m_seal;
    Io m_io;
    int m_fd = -1;
    std::string m_path; // of the open file
    std::string m_id;
    std::uint64_t m_committed = 0;
    std::uint64_t m_sequence = 0;
    std::uint64_t m_users = 0;
    Hash m_chain{};
    bool m_found = false;
    std::vector<Earlier> m_earlier;
    std::vector<std::string> m_names; // the files of the directory, the newest first
    std::string m_kept; // frames of the next commit
    std::uint64_t m_keptSequence = 0;
    std::uint64_t m_keptUsers = 0;
    bool m_keptDay = false;
    Hash m_keptChain{};
};

}}

#endif
