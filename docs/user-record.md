# The user record

With `demo` in `GATEWAY_AUTH_MODES` the users table is the only place that knows a username, its password hash and its
userId. `GATEWAY_USER_RECORD_DIR` gives it a second copy: a file on the gateway's host that gets every user as a sealed
record. A registration is confirmed only when its record is on the disk.

## Settings

| Setting | Meaning |
|---|---|
| `GATEWAY_USER_RECORD_DIR` | an absolute path to a directory the gateway may write; it holds nothing else |
| `GATEWAY_USER_RECORD_CERTIFICATE` | whom the records are sealed for: an X.509 certificate with an EC key on P-256, base64 of its DER form on one line. Its dates and its issuer are not checked |

Both or neither, and only with `demo`; anything else ends the process with exit 78. The gateway needs the certificate
only: it cannot open a record. Keep the private key somewhere else.

```
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -days 3650 -subj /CN=user-record \
  -keyout reader.key -out reader.pem
openssl x509 -in reader.pem -outform DER | base64 -w0
```

One gateway writes the record of one database. Two gateways with this setting on the same database would each write the
other's users again and again.

## What a registration does

1. Room for the record is taken in the file.
2. The row is inserted with `pending`.
3. The record is written and synced, then the file's committed length.
4. The row gets `recorded_in`, the id of the file, and `pending` is cleared.
5. The answer is 201.

| What happened | Answer | The account |
|---|---|---|
| no room, or the file cannot be written | 503 `REGISTRATION_UNAVAILABLE` | none was made; the username is free |
| the database went away in between, or a disk that does not say what it holds | 503 `REGISTRATION_UNCONFIRMED` | not known; the row, if there is one, cannot log in until the gateway has finished it |
| too many registrations at once | 503 `AUTH_BUSY` | none was made |

Login, logout and token lookups never wait for the file. A user whose row is in the table without a record (from before
the record was switched on, for example) logs in as ever; only a `pending` row cannot.

A row whose `recorded_in` is not the open file's id is written into the file: after the start, and after every failure.
A row another process inserted (an older gateway during an update) is found within a minute.

The file can hold users that the table lacks: the database is new, or was put back from an older backup. Then nobody
can register (503 `REGISTRATION_UNAVAILABLE`), because the names and ids in the file are taken, and
`/health` says that the users have to be loaded from the record. Users whose row is there log in as ever. The database
keeps in `user_record_files` how many user records of a file it knows and whose the next ones are, so a gateway that was
killed between the record and the row's mark goes on by itself. A load reads the whole file, fills an empty `users` table
and, in the same transaction, writes the file's id and its number of `U` records into `user_record_files` (`writing` empty).
The gateway looks again on its own; it needs no restart. A database put back from a backup needs one step more before a
gateway starts on it: its open registration deposits ([README](../README.md#rest-api)).

A new certificate, or a newest file that is damaged, gets a new file, and the old one stays as it is. Before the new file
is made, the old one's users are asked for in the same way, and those of the files before it back to one with a `D` record;
of a damaged file those count that can still be read, and at least one. When the damaged file itself cannot be loaded, load
a whole copy of it. If there is none, move it out of the directory: the gateway then judges by the files that are left.
Files of another genesis do not count.

A file that has fewer users than the database knows of it was put back from an older copy: it stays as it is, and a new one
gets every row. When the open file is removed, replaced or written over while the gateway runs, the gateway notices it
within a minute and looks for its files again as at a start.

So a new directory, a new certificate or another genesis gets a file with all users. An account finished this way has no
registration deposit.

`/health` `auth.userRecord` and the metrics `user_record_ok`, `user_record_records`,
`user_record_last_sync_seconds` and `user_record_failures_total` show the state. `user_record_ok` is 1 only while every
row is in the file: alert on 0 for a minute. The table is read in steps of 20000 rows and registrations go on in between;
the first file of some millions of users takes minutes, and `user_record_records` counts up meanwhile.

## The file

`users-<created, microseconds, 20 digits>-<file id>.rec`, mode 0600, one per genesis and certificate. Integers are little-endian.

| Bytes | Content |
|---|---|
| 0 to 7 | `OEUSERS1` |
| 8 to 15 | the committed length: bytes from there on are nobody's record. Read it first and no further than it says |
| from 16 | records, one after the other |

A record:

| Bytes | Content |
|---|---|
| 4 | length n of the content |
| 1 | kind: `H` head, `U` user, `D` day |
| 8 | number: 0 is the head, then 1, 2, ... |
| n | content |
| 32 | SHA-256 over the 32 hash bytes of the record before (zeros for the head) and this record's bytes up to here |

The head's content is JSON in the clear: `format` (1), `file` (the id), `genesisId`, `key` (SHA-256 of the certificate's
DER, hex) and `createdAtUs`. The content of the others is a DER CMS message: AuthEnvelopedData with AES-256-GCM, the key
agreed over P-256 with the X9.63 derivation and SHA-256. `openssl cms -decrypt -inform DER -inkey reader.key -recip
reader.pem` opens it. Inside is JSON whose `file` and `record` repeat the record's place:

- `U`: `userId`, `username`, `passwordHash`, `createdAtUs`.
- `D`, once a day and when a file has got every row: `rows`, `highestUserId`, `atUs`.

Numbers are decimal strings. One user can have more than one record, all with the same content. The hash chain shows
damage and missing pieces; it is no signature, and whoever can write the file can write a new one.
