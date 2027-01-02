# Open Exchange gateway

Four C++20 processes in front of the Open Exchange core and its matching engine. They share one static library,
`gw_common`.

| process | what it does | PostgreSQL |
|---|---|---|
| `oe-gateway` | REST | writes the users and their tokens (`demo` auth), reads the order history and the balance movements |
| `oe-stream` | WebSocket user streams and the engine status feed | reads the users and their tokens (`demo` auth), writes nothing |
| `oe-projector` | brings the core's order journal into the history that `oe-gateway` reads | writes the order history |
| `oe-marketdata` | public market data: books, trades, tickers and candles on a WebSocket, candles over HTTP | writes and reads the market history |

`oe-gateway` and `oe-stream` are stateless: each copy has its own cluster session, caches and rate limits, so run N
copies of each. With `demo` auth they share the users database.

`fix/` holds a FIX 4.4 codec library. No process serves FIX.

## Build

Requirements: a C++20 compiler, CMake 3.30 or later (the Aeron 1.54 floor), Java 21 (SBE code generation
inside cluster-tools), `uuid-dev`, `python3`, `curl`.

```
scripts/build-cluster-tools.sh .deps/cache .deps/prefix
scripts/build-deps.sh .deps/cache .deps/libs
scripts/fetch-cluster-tools.sh .deps/cache --verify-only    # prints -DCLUSTER_TOOLS_SOURCE_DIR=<dir>
cmake -S . -B build -DCMAKE_PREFIX_PATH=$PWD/.deps/prefix -DGW_DEPS_PREFIX=$PWD/.deps/libs \
  -DGW_CLUSTER_TOOLS_SOURCE_DIR=<dir>
cmake --build build
ctest --test-dir build --output-on-failure
```

`dependencies.lock` pins cluster-tools by commit sha and source tarball sha256, and pins the money schema by
its git blob in core, id, version and sha256. `scripts/fetch-cluster-tools.sh` refuses any mismatch, and the CMake
configure refuses a package built from another commit or carrying another schema. To re-pin:
`scripts/repin-cluster-tools.sh <40-hex commit>`, review the diff, commit the lock.

SBE schema ids are unique across the repos: `sbe-schema-ids.txt` lists every id in use (the same file in core,
match, cluster-tools, gateway and tools). The `sbe_schema_ids` test holds the lock's money schema id and every
hand-written `*_SCHEMA_ID` constant to it; a new constant has to be mapped to its schema in `tests/CMakeLists.txt`.

The lock also pins Boost, OpenSSL and libpq by source tarball and sha256. `scripts/build-deps.sh` builds them and
`-DGW_DEPS_PREFIX` names them; configure checks the build stamp
and the version headers against the lock. `-DGW_PG_TESTS=ON` runs the PostgreSQL tests in docker. A security
fix in one of them is a re-pin of the lock.

The test-only controls (`GW_NC_*`, `GW_TC_*`, `MD_NC_*`, `MD_TC_*`, `PROJ_NC_*`, `PROJ_TC_*`) are defined only on
targets under `tests/`. At the end of the configure every target of every directory whose source directory is outside
`tests/` is checked, installed or not, so nothing is listed by hand. Configure fails when a control reaches one of
them, or anything it links transitively, by any way in: target or source definitions and options, interface
definitions and options, directory definitions, or `CMAKE_<LANG>_FLAGS`.
An `OE_PROJECTOR_CONTROL` build takes `PROJ_*` on the projector target only. CI also configures Release with
`compile_commands.json`, and `scripts/check-release-controls.py` fails on a control in any published source's
compile command.

## Run

Every setting comes from the environment. Every problem is reported in one pass and the process exits 78. An
unknown name with the process's own prefix is refused, and `oe-stream` also refuses every `GATEWAY_` name it does not
read (the shared auth keys `GATEWAY_ALLOW_DEV_AUTH`, `GATEWAY_API_KEYS_FILE`, `GATEWAY_JWT_SECRET_FILE`,
`GATEWAY_PG_URL`, `GATEWAY_TOKEN_CACHE_TTL_MS` and `GATEWAY_TOKEN_STALE_MS`): an `oe-gateway` setting in its
environment would be ignored. All binaries accept `--version`. The projector also accepts `--rebuild`, `--journal-heads`
and `--begin-at`.

A PostgreSQL URL is `postgresql://user@host:port/database` (`MD_PG_URL` may leave out the user; one it names must be
`MD_PG_USER`). Its parameters are `passfile=<path>`, `sslmode` and `sslrootcert`, each at most once. `sslmode=require`
demands TLS; `verify-ca` and `verify-full` also check the server's certificate against `sslrootcert=<absolute path>`,
which they need and which must be readable at the start. No other `sslmode` is taken; without it TLS is used when the
server offers it, unchecked. Every `PG` variable the PostgreSQL client library reads for itself (`PGHOST`, `PGOPTIONS`,
`PGSSLMODE`, `PGSERVICE` and the others) is refused.

Every binary also accepts `--describe`: one JSON line of the environment keys its settings pass reads, the
interfaces it provides (the public API version, the history and market history database schemas, the capabilities
such as `market-catalog`) and the version range each of its decoders accepts. The package manifest (contract 2) is
written from these lines: `provides` and `settings` from the binaries, `requires` from `interfaces.json`, which the
publish job refuses when it differs from a range a binary describes. The package provides `market-catalog` only when
every architecture describes it and each binary reports the package commit.
Other arguments exit 64 before a setting is read.
`/health` lists every setting in force with its source, secrets redacted. Required settings for `oe-gateway` and
`oe-stream` (`<P>` is `GATEWAY` or `STREAM`):

- `<P>_DRIVER_MODE`: `embedded` (dev and demo) or `external` (production, the host `aeronmd`).
- The driver directory for the chosen mode: `AERON_DIR` for external, `<P>_DRIVER_DIR` for embedded.
- `<P>_CORE_INGRESS`.
- `<P>_CORE_INGRESS_CHANNEL`: exactly `term-length` and `mtu` (any other Aeron parameter, or one named twice, refuses
  the start).
- `<P>_CORE_RESPONSE_CHANNEL`: exactly `endpoint`, `term-length` and `mtu`.
- `CORE_AUTH_CREDENTIAL`: a gateway key.
- `<P>_INSTANCE_ID`: a positive int64.
- `<P>_ENVIRONMENT_ID` (optional, `MD_ENVIRONMENT_ID` too): the environment's id, a DNS label, named in
  `GET /ready/edge`.
- `GATEWAY_HTTP_BIND` or `STREAM_WS_BIND`: a loopback address only. These are plaintext backends for a same-host TLS
  terminator; expose only HTTPS and WSS to clients.
- `<P>_ADMIN_BIND`: IPv4, never the public bind.
- `<P>_AUTH_MODES`.
- `GATEWAY_TRUSTED_PROXIES`, `STREAM_TRUSTED_PROXIES`, `MD_TRUSTED_PROXIES`: the addresses (IP or CIDR list) of the
  proxies in front of the process, usually the same-host TLS terminator (`127.0.0.1`). Every per-source quota and
  budget is keyed on the client the proxy names, so the terminator must set `X-Forwarded-For` (or the header named by
  `<P>_CLIENT_IP_HEADER`) to the client's address on every request and WebSocket upgrade; the right-most address that
  is not a trusted proxy is the client. There is no default: unset refuses the start. `none` says the TCP peer is the
  client; it is refused for `oe-gateway` and `oe-stream` (their public listener is loopback only, so their peer is
  always a proxy) and for `oe-marketdata` when `MD_PUBLIC_BIND` is a loopback address.

Set `MD_EXPECTED_MARKETS` to the comma-separated IDs the ME serves at the start, for example `1,2,3,4,5,6`.
Each ID must be unique and in 1..500. The list is a minimum: every listed book must be fresh for book readiness, and
another market in 1..500 is served, without a restart, from the first book frame or trade the ME sends of it (after a
restart also from its stored trades and candles). Such a market counts for book readiness from its first snapshot on.
A subscription may name any ID in 1..500: until something of that market arrives, the client gets an empty book with
`"stale":true`, as for a listed market without a snapshot, and the first frame follows on the same subscription.
`/api/candles` answers such an ID with an empty list. Neither puts it on `/health` or into readiness. An ID outside 1..500
is refused on both; its book frames are dropped, and a trade of one halts the tape before advancing its cursor. `/health` lists every served market under
`books` with its freshness (`state`, `lastFrameAgeMs`), whether it is in the list (`expected`) and whether readiness is
judged on it (`required`).

`oe-marketdata` reads the books from the matching engine's market data stream, which arrives on its egress address and
port (`MD_ME_EGRESS_ENDPOINT`). The trades, tickers and candles come from the ME settlement journal. It holds a GATEWAY-class ME session with `ME_AUTH_CREDENTIAL` (`keyId:GATEWAY:secretHex`) and presents
the same credential at connect to every archive of `MD_ME_JOURNAL_ARCHIVES`: the ME settlement journal archive admits
only a reader whose GATEWAY key the member lists in `SETTLEMENT_JOURNAL_READER_KEY_IDS`, so add that key id there on
every ME member. A credentialed reader sends no `stopReplay` (the archive refuses it from a reader); closing the
replay subscription ends the replay. `oe-projector` reads the core's order journal from the member archives and
presents the GATEWAY key of `HISTORY_PROJECTOR_CLUSTER_KEY_FILE` at connect; list its key id in
`CORE_ARCHIVE_READER_KEY_IDS` on every core member. A member that refuses the login is named once in the log and in
`/health` `projector.follow.loginRefused`, and counted in `refused_logins_total`; a member that cannot be reached is not.

Sizes, timeouts and cadences are settings with defaults, not limits; `/health` shows the value in force.
`<P>_DRIVER_TIMEOUT_MS` (default 10000) must be 3000 to 60000: below that a driver hiccup reads as a
dead driver.
`<P>_RECONNECT_DELAY_MS` (default 1000) spaces session reconnects; `<P>_REGISTER_RESEND_MS` (default 5000)
resends an unanswered registration.

`GATEWAY_IDLE`, `STREAM_IDLE`, `MD_IDLE` and `HISTORY_PROJECTOR_IDLE` take exactly `busy_spin`, `backoff` or
`sleep` (unset: `backoff`); any other value refuses the start (78). The mode sets the duty thread's idle policy and,
with the embedded driver, every agent of the driver: `backoff` spins 100, yields 100, then parks 100 us (the driver at
Aeron's default), `sleep` parks 1 ms after an iteration without work with no spin and no yield (the driver's agents
sleep 1 ms), `busy_spin` never yields or sleeps (the driver's agents spin). An external driver's idle strategy is its
own (cluster-tools `driver-idle-<mode>.properties`). `/health` (`duty.idleMode`) and `/metrics` (`<p>idle_mode`)
show the mode in force.

In external mode a directory named by `AERON_DIR` that does not exist means the driver is not up yet (`AERON_DIR` itself is required, exit 78): the process exits 70 after the
driver timeout so the service manager retries it. Order the unit after `aeronmd` anyway.

Admin endpoints are served on the admin bind only, from the moment the process binds: `/health`, `/ready`
(503 lists the failing conditions by name, `driver_connected` first), `/ready/session` (oe-gateway and
oe-marketdata), `/ready/book` (oe-marketdata) and `/metrics` (Prometheus). Exact paths, `GET` only, no query string (405, 404, 400). `oe-stream` also takes `PUT` and
`DELETE` on `/maintenance/core` and `/maintenance/matchingEngine`, from loopback only (see Engine status).

`oe-gateway` `/ready` conditions, each failing one listed by name: `driver_connected`, `storage_space`,
`session_connected`, `session_registered`, `core_version`, `config_loaded`, `gate_open`, `keepalive_fresh`, `timeout_streak`,
`public_listener`. `/ready/session` checks only the driver, the session and `core_version`. `config_loaded` needs a core
that has applied a configuration (config version above 0). `core_version` fails while the core sends another money schema
version than this build reads (`match_version` of `oe-marketdata`: the matching engine and the order schema); the answer
names the version seen under `reasons`.

`GET /ready/edge` is the one readiness served on the public listener of `oe-gateway`, `oe-stream` and
`oe-marketdata`, for a load balancer's health check of that backend: the same answer shape as `/ready`, plus
`"environment":"<id>"` when `<P>_ENVIRONMENT_ID` is set (a check from outside proves which environment answers at a
public name), nothing else.
oe-gateway: every `/ready` condition except `gate_open` (the gate is global, so it never tells one backend from
another; while it is closed the routes answer for themselves and cancels, balances and withdrawals still flow, withdrawals not
while the core checks itself after a restart or a leader change, waits for an operator to open it, or is behind).
oe-stream: its `/ready`. oe-marketdata: `driver_connected`, `me_session` and `match_version` (never `book_fresh`: a stale book
is marked in its own frames). `GET` only (405), no query string (400). On `oe-gateway` it is counted in
`requests_total{route="ready_edge"}` and has its own per-source budget (`GATEWAY_EDGE_READY_SOURCE_RATE` 10/s, burst
`GATEWAY_EDGE_READY_SOURCE_BURST` 20; a 429 with `Retry-After` past it).

## Core session

`oe-gateway` holds one GATEWAY cluster session. It counts as registered only after the core's AdminAck
arrives at the exact money schema version, and it registers again on every new session and every new
leader; nothing is offered before that. Requests in flight are offered once more after a new leader, with
the same correlation id and request id, so a keyed command replays its stored decision. Reads share a query
budget; above it the gateway answers overloaded instead of queueing.

A session whose connect attempts the media driver refuses for storage space reads not ready
(`storage_space`) and counts `gateway_storage_starved_seconds_total`. After 30 s of continuous refusal it
exits 70, so the service manager restarts it.

## Wire

`oe-gateway`, `oe-stream` and `oe-projector` speak exactly the money schema `dependencies.lock` pins (id 2, version
15), through the cluster-tools codecs. `oe-marketdata` reads the matching engine's order schema (id 1, version 15). Every egress frame is checked before any field is read. A wrong schema, any other
version, an unknown template, wrong lengths, trailing bytes and unnamed enum values are refused. The one exception is a
reason: a gate reason or a reject reason this build does not know keeps its frame. The gate then reads as closed and a
refusal is answered as one (reason `OTHER`), so a newer core never leaves the gateway showing an open gate or a client
without an answer. The history projector still refuses an order record with such a reason. Refusals
are counted in `gateway_decode_refused_total` and logged rate-limited (the first, then every 1000th, with
the count). Frames the core sends on a subscribed channel that the gateway does not read (`OrderFault` and
`ExchangeHoldState`, CONTROL broadcasts, and `SettleFault`, which the core can
broadcast to a new session before its registration sets the channel mask) are counted in `gateway_wire_ignored_total{template}` and never logged. A frame reaches
its handler only after it decoded completely.

`tests/golden/regen.sh <core-cluster.jar>` regenerates the golden corpus. It accepts only a jar whose
Build-Sha and `sbe/money-schema.xml` sha256 match the lock.

Exit codes: 0 clean stop; 70 process health (driver death or timeout, conductor heartbeat, duty watchdog, a
stop bound hit); 75 temporary; 78 configuration (set `RestartPreventExitStatus=78`).

## Auth

`oe-gateway` serves `/api/v2` on the loopback-only `GATEWAY_HTTP_BIND` backend (Boost.Beast,
`GATEWAY_IO_THREADS` `gw-io` threads), with
`POST /auth/register`, `POST /auth/login`, `POST /auth/logout` and `GET /auth/me`. `GATEWAY_AUTH_MODES` takes:

- `api-key`: `X-API-Key`, keys from `GATEWAY_API_KEYS_FILE` as `key:userId`.
- `jwt`: `Authorization: Bearer`, HS256, secret from `GATEWAY_JWT_SECRET_FILE`. The header is exactly
  `{"alg":"HS256","typ":"JWT"}`; the payload takes `sub` (the userId) and `exp` (both required), `nbf` and `iat`, and
  nothing else.
- `demo`: an opaque token, stored as SHA-256 in PostgreSQL (`GATEWAY_PG_URL`). The schema is `db/migration`;
  `oe-gateway` applies it in the background after its start, under an advisory lock, and records its sha256;
  `oe-stream` only verifies it and picks it up without a restart. One migration has `GATEWAY_PG_SCHEMA_TIMEOUT_MS`
  (600000, at least `GATEWAY_PG_STATEMENT_TIMEOUT_MS`); a failure is tried again every `GATEWAY_PG_RETRY_MS`, with a
  WARN when its cause changes. Until then
  requests that need the users database, those with a `demo` token included, answer 503 AUTH_UNAVAILABLE; `/ready` and
  the other credentials do not depend on it.
  `/health` `auth.usersStore`: `schema not applied yet`, `schema not applied, retrying: <last error>`, `ready`, or
  `schema mismatch: ...` (this build and the database disagree: not tried again before a restart).
  `GATEWAY_USER_RECORD_DIR` with `GATEWAY_USER_RECORD_CERTIFICATE` keeps a sealed second copy of the users on the
  gateway's host ([docs/user-record.md](docs/user-record.md)); a registration is then confirmed only when its record is
  on the disk. Every migration says whether an older build may go on with it (`-- older builds: yes|no, <why>`; the build
  stops without it, and the answer is kept in `gateway_schema_migrations.older_builds`). A build that finds newer
  migrations goes on when every one of them says `yes`. Otherwise, or without an answer, it goes on while it runs, and
  after a restart it reports `schema mismatch` and answers 503 to every login: then `oe-gateway` and `oe-stream` must
  come from the newer release.
- `dev`: only with `GATEWAY_ALLOW_DEV_AUTH=1`.

A missing or bad key or secret file stops the process with exit 78. A credential is never read from a URL, and
no request can name a user. Password hashing (PBKDF2-SHA256, `GATEWAY_PBKDF2_ITERATIONS`, default 600000; a stored hash keeps its own count) runs on `gw-hash`
(`GATEWAY_HASH_THREADS`, `GATEWAY_HASH_QUEUE`; a full queue is 503 AUTH_BUSY). Users-store calls run on
`gw-pg-auth`. Register and login are rate limited globally and per source address (`<n>/s` or `<n>/min` plus a
burst; `GATEWAY_TRUSTED_PROXIES` decides the source; IPv6 sources share a budget per
`GATEWAY_SOURCE_IPV6_PREFIX`, default 64; `/ready` shows in
`trustedProxies` whether any request came through the list). Registration asks the core whether the new userId already exists and
refuses with 503 IDENTITY_STORE_INCONSISTENT when it does.

Bearer tokens the gateway has not cached cost a users-database lookup, with their own budget per source:
`GATEWAY_TOKEN_LOOKUP_RATE` (60/min) and `GATEWAY_TOKEN_LOOKUP_BURST` (20), above it 429 RATE_LIMITED. At most
`GATEWAY_TOKEN_LOOKUP_INFLIGHT` such lookups wait at once (default half of `GATEWAY_PG_QUEUE`), so random tokens
cannot starve login or register. After a failed database connect, calls fail at once for `GATEWAY_PG_RETRY_MS`
(1000); a cached token is still served until `GATEWAY_TOKEN_STALE_MS` (30000, at most 60000) after its last confirmation.

Runbook: a registration refused because the core knows the id (`gateway_user_id_conflict_total`) uses up that
`demo_user_seq` value; one refused for another reason gives its id to the next registration (until a restart).
Alert on any rise, and after a restore set the sequence above the highest userId the core knows.

New users get ids from 1000000 to 999999999. `gateway_user_ids_left` and `gateway_user_ids_used_percent` show what is
left, and the log warns from 80 % on; with none left, register answers 503 REGISTRATION_FULL and everybody who has an
account goes on.

## REST API

The full client reference (every route, body, status code, error string and stream frame) is [docs/api.md](docs/api.md).

- Public: `GET /markets` and `GET /status`.
- Orders: `POST /orders` (`Idempotency-Key` required), `GET /orders?marketId=`, `GET|PUT|DELETE /orders/{orderId}`,
  `POST /orders/cancel` (`{orderIds}` or `{all:true}`, at most `GATEWAY_BULK_CANCEL_MAX` per request).
- `GET /balances`, and `GET /balances/movements?assetId=&limit=&cursor=` (see Balance movements below).
- `POST /balances/deposit|withdraw`: only with the treasury lane, otherwise 404 FEATURE_DISABLED.
- History: `GET /orders/history?limit=&cursor=&marketId=&status=` and `GET /fills?limit=&cursor=&marketId=&orderId=`,
  and `GET /orders/{orderId}` for an order that is no longer open (see History below).

Every input takes an exact field set: a body field or query parameter the route does not name, a missing required
field, a key named twice in a JSON object (at any depth) and a body on `GET`, `DELETE` or the preflight are refused
with 400 VALIDATION, naming it.

Money is a decimal string (at most 8 fraction digits) and ids are decimal strings. Errors are
`{error, code, reason, detail, keyFinal}`. `keyFinal: true` appears only on a reject of a request that carried
an `Idempotency-Key`, and means a retry with the same key gets the same answer. A 504 OUTCOME_UNKNOWN means retry
with the same key inside `idempotencyWindowMs` (`moneyIdempotencyWindowMs` for a deposit or a withdrawal; both shown in
`/status`).

Bulk cancel takes one principal token per order id plus one, never more than one full bucket
(`GATEWAY_PRINCIPAL_BURST`); near the bucket size it can get 429 shortly after other requests: wait for
`Retry-After` and resend, nothing was sent. `all:true` is charged one token for the read, then at most
`burst - 1` for the cancels.

History. The four history reads come from the history projection's relations, defined in
`sql/history_read_contract_v1.sql`; the projection owns them and the gateway's role needs SELECT on those four
relations only. `sql/history_projection.sql` grants them to the role `oe_history_reader`: make the gateway's login
role a member (`GRANT oe_history_reader TO <gateway role>`). The schema creates that role when the projector's role
has CREATEROLE; otherwise create it first (`CREATE ROLE oe_history_reader NOLOGIN`), or the projector refuses to start
and names the role. They are read when `GATEWAY_PG_URL` is set, on `GATEWAY_PG_HISTORY_POOL` read-only connections of
their own with their own queue (sized by `GATEWAY_PG_QUEUE`), so a history storm never takes a connection from login.
Placing, amending and cancelling an order never read the history.

History retention. Nothing in this repo deletes history on its own: kept forever by default. When the operator runs
an age-based retention job, history older than the retention window is removed: `gateway_history_prune_v2(before_us,
max_orders)` (`sql/history_projection.sql`) deletes old terminal orders (`FILLED`, `CANCELLED`, `REJECTED`,
`EXPIRED`, `updatedAt` before the cutoff; every cutoff is epoch microseconds of cluster time, like the stored times) whole, with their fills and their trail, and never touches an open order;
`market_trades_prune_v2(before_us, max_rows)` (`sql/market_history_retention_v1.sql`) deletes the oldest trades of
`oe-marketdata`'s tape, market by market, and always keeps the newest 1000 trades of every market however old (the
cold start reads the newest `MD_RECENT_TRADES`, which may not exceed 1000). A removed order reads like an unknown one:
`GET /orders/{orderId}` and its trail answer 404, the pages just hold fewer rows. Both functions run as their owner
(SECURITY DEFINER, fixed search_path) and the role `oe_history_pruner` holds EXECUTE on them and no right on any table,
so what they do is all a member can do: make the job's login a member (`GRANT oe_history_pruner TO <role>`). The
schemas create that role when the writer's role has CREATEROLE; otherwise create it first (`CREATE ROLE
oe_history_pruner NOLOGIN`), or `oe-projector` and `oe-marketdata` refuse to start and name the role. PostgreSQL 14 or
later (tested with 16.9).

Balance movements. `GET /balances/movements` reads the core money database, never the history projection: the one
view `gateway_balance_movements_v2` (reference copy `sql/money_read_contract_v2.sql`), which the core projector's
migration V002 creates with the role `oe_money_reader` (SELECT on that view only; V005 renamed it from v1 when the
cluster time moved to microseconds: `at_us`). Make the gateway's login role for
that database a member (`GRANT oe_money_reader TO <gateway role>`) and set `GATEWAY_MONEY_PG_URL`; it is read on
`GATEWAY_PG_MONEY_POOL` (2) read-only connections with a queue of their own. Unset, the route answers 503
MOVEMENTS_UNAVAILABLE; no other database stands in for it. Display only: nothing replays settlement from it.

- Pages are `{items, nextCursor, asOf:{ageMs, stale, eventSeq, completeFrom}}`, newest first, keyset only: send `nextCursor` back unchanged with the
  same filters (a cursor from another route or filter is 400). `nextCursor: null` is the last page. `limit` defaults
  to `GATEWAY_HISTORY_LIMIT_DEFAULT` (100); above `GATEWAY_HISTORY_LIMIT_MAX` (1000) is 400. A row whose key does not
  change is served exactly once; an order updated during a walk moves to the top, so a walk that has not reached it
  yet does not serve it and a walk started over from the top does.
- `asOf.ageMs` is the age of the projection's last beat, measured by the database clock: history is complete as of that long ago. `asOf.stale` is true above `GATEWAY_HISTORY_STALE_MS` (5000). `asOf.eventSeq` is the projection's cursor: every fill or order event up to it is in the answer. `asOf.completeFrom` (epoch microseconds) is set when the history does not begin with the first order: nothing that happened before it is in any answer; `null` means it is complete. With `GATEWAY_HISTORY_MAX_AGE_MS` set (default 0, off; must be above the stale bound) older history is 503 HISTORY_UNAVAILABLE. History of another core genesis than the gateway's last CoreConfigReport, or before the gateway has read one, is always 503. `/health` shows `history:{ageMs, stale, cause, eventSeq, probedAgoMs}` from a probe every `GATEWAY_HISTORY_PROBE_MS` (5000); the metric is `gateway_history_age_ms`.
- `GET /orders/{orderId}` of an order that is not open answers from history; an unknown order and another user's
  order both answer the same 404. An id above the projection's `applied_order_id` with no row yet answers 503
  HISTORY_UNAVAILABLE with `Retry-After` from `GATEWAY_HISTORY_LAG_RETRY_AFTER_MS` (1000), never 404.
- `GET /orders/{orderId}/trail` lists every journal record of the caller's own order, oldest first by `eventSeq`
  (keyset pages, the same limits), with `asOf`. Unknown and another user's order are the same 404; the lag rule above
  applies.
- Each read has one deadline, `GATEWAY_PG_STATEMENT_TIMEOUT_MS`, counted from when it is queued. A full queue, or a
  read still queued at its deadline, is 503 HISTORY_BUSY (`Retry-After` from `GATEWAY_HISTORY_BUSY_RETRY_AFTER_MS`,
  1000). No URL, no projection, no heartbeat, an unreachable database or a timeout is 503 HISTORY_UNAVAILABLE
  (`Retry-After` from `GATEWAY_HISTORY_RETRY_AFTER_MS`, 60000); the cause is in `gateway_history_reads_total`. A
  connection the server dropped is retried once on a fresh connection.

Use demo balances only in development or test environments. The default is off. Set
`GATEWAY_ALLOW_TREASURY_LANE` to `manual-devbox` or `manual-test` to keep registration balances at zero.
These modes require an environment ID, a treasury credential and explicit `assetId:CODE:amount` limits.
Manual transfers require a demo user's bearer token. API keys cannot use manual allowances.
For isolated development and test ledgers, `funded-devbox` and `funded-test` let operators configure
one-time registration amounts separately from manual limits and simulator deposits. See
[Demo transfers](docs/api.md#7-treasury-lane-demo-faucet).

Legacy demo with automatic registration deposits requires `GATEWAY_TREASURY_CREDENTIAL` plus `GATEWAY_ALLOW_TREASURY_LANE=1` plus
`GATEWAY_FAUCET_MAX_AMOUNT` (`assetId:amount,...`; an amount above 92233720368.54775807 stops the process at boot), rate limited by `GATEWAY_FAUCET_RATE` with burst `GATEWAY_FAUCET_BURST` (default: one period's count). A deposit or withdraw
retried after a 504 also takes a faucet token. A TREASURY key can credit any user; the caps in the gateway only
guard against bugs. Registration funding never re-sends a deposit whose outcome is unknown, because the core
remembers a request only for a while and a later one could credit twice: `funded` is false and
`gateway_register_funding_unknown` counts it. A deposit the core refuses for now, or that could not be sent, was surely
not booked: it is noted in the user's row (`open_funding`), sent again within half a minute and otherwise at the next
login. Before each such send the note moves to `sent_funding`, which no gateway sends again.

Runbook: a users database that was put back from a backup can have a deposit in `open_funding` that was sent since. Before a
gateway starts on it, note all of them as sent:

```sql
UPDATE users SET sent_funding = ARRAY(SELECT unnest(sent_funding) UNION SELECT unnest(open_funding)), open_funding = '{}'
WHERE open_funding <> '{}';
```

Users loaded from the user record ([docs/user-record.md](docs/user-record.md)) need nothing: their rows have no notes.

## User stream

`oe-stream` serves each user's own orders, fills and balances over WebSocket at `/ws/v2`, from its own
GATEWAY session to the core. It holds no state that survives a restart, and it does not link the order or
money encoders (`tests/link` checks the compile, the link and the symbols).

Credential, exactly one of:

- `Sec-WebSocket-Protocol: bearer, <token>`
- `Authorization` or `X-API-Key`
- a first frame `{"op":"auth","token":"..."}` within `STREAM_WS_AUTH_TIMEOUT_MS`

Or none, for the engine status only: a first frame `{"op":"subscribe","channels":["engine"]}` opens an
anonymous connection that gets `engine` and `election` frames and nothing of any user, at most
`STREAM_ANON_MAX_CONNECTIONS` (500, below `STREAM_MAX_CONNECTIONS`) per instance (docs/api.md 5.8).

Connection admission also keeps one actor below the global pool. Before its request head a socket has no known client,
so only instance-wide bounds apply: `STREAM_MAX_CONNECTIONS`, and at most `STREAM_MAX_PENDING_HEADERS` (256) sockets
that have not delivered their head within `STREAM_WS_AUTH_TIMEOUT_MS`. From the head on, one client source (the
`STREAM_TRUSTED_PROXIES` rule above) holds at most `STREAM_SOURCE_MAX_CONNECTIONS` (64) connections, of which at most
`STREAM_SOURCE_MAX_PENDING` (8) are not authenticated yet (IPv6 shares a `STREAM_SOURCE_IPV6_PREFIX`, default /64);
above either the upgrade is answered 429. One authenticated user holds at most `STREAM_USER_MAX_CONNECTIONS` (8). All
are configurable; the pending-head, source and user totals must remain below `STREAM_MAX_CONNECTIONS`. `oe-marketdata`
applies the same admission with `MD_MAX_PENDING_HEADERS` (256), `MD_SOURCE_MAX_CONNECTIONS` (64) and
`MD_SOURCE_MAX_PENDING` (8, requests of one source still being answered).

A query string is refused with 400. Any `userId` in a client frame closes the connection with 4003. Other
close codes: 1008 auth failure or timeout, 1013 users store unavailable, ring full, user cap, the resume rate or the anonymous cap, 1001 idle.

Client frames: `subscribe` `{channels: orders|fills|balances|engine, resume:{eventSeq}?}`, `unsubscribe`, `ping`,
each with exactly these keys; another key or a key named twice is an `error` frame. A signed-in connection may send 10 ops
a second (burst 50; above: `error` RATE_LIMITED) and one user resume 2 times a second (burst 32; above: close 1013).
Server frames: `subscribed`, `snapshot`, `order`, `fill`, `balance`, `admission`, `heartbeat` `{eventSeq}`,
`pong`, `resync` `{reason}`, `error`, `engine`, `election`.

Resume. Keep the last `eventSeq` of any frame, heartbeats included, and resume from it. A resume the stream
cannot serve gets `resync` `RESUME_TOO_OLD` and a snapshot. A resume from N first repeats the user's `fill` of event N,
because a connection can end between the `order` and the `fill` of one event: a client drops a repeated fill by
`tradeId` and `orderId` together. After a resync, fills between your last frame and
the snapshot may be missing; read them from `GET /fills`.

Snapshots. A user's open orders come from the core in pages and are stitched by log position: the first page
exclusive, the last inclusive, so no event is lost or doubled between pages. No snapshot is read until the
first head probe has set the watermark; a failed first probe is asked again at once. Order caches are dropped
on every re-registration, a leader change included. Re-snapshots after an overrun are paced by
`STREAM_QUERY_RATE` and `STREAM_QUERY_BURST` (default 10, below the rate, so a storm second stays within 1.2x the rate).

Slow clients. Each connection's bound (`STREAM_WS_QUEUE_MESSAGES`, `STREAM_WS_QUEUE_BYTES`) counts the frames
waiting in `oe-stream` and the frames the writer holds unwritten. The byte test leaves out the largest frame
sent since the connection was last empty, so a snapshot larger than the byte bound still goes out; what
queues behind it must fit. At the bound the connection is closed 4001. Queued order frames for one order
coalesce to the latest; fill frames never do. All connections together hold at most `STREAM_WS_QUEUE_TOTAL_BYTES`
(64 MiB); above it the one that holds the most is closed 4001. The queues grow on demand, so size the process for this
total and not for the number of connections. If the client has stopped reading, the close frame cannot pass
the blocked write and the connection ends as a socket close after `STREAM_WS_IDLE_MS`. The duty thread and
other clients are not affected.

`/ready` requires a registered session, a core of this build's money schema version (`core_version`), no open event gap, a head probe answered within
`STREAM_READY_STALE_MS` and the listener accepting. A closed admission gate does not affect it. `STREAM_READY_STALE_MS` must be above `STREAM_HEAD_PROBE_MS` and `STREAM_WS_PING_MS` below `STREAM_WS_IDLE_MS`; otherwise the process stops at boot.

Engine status. Every connection gets an `engine` frame on connect and again on change, at most once per
`STREAM_ENGINE_FRAME_MIN_MS` (a held frame goes out as soon as the cap allows), and `election` frames with
phase `start` and `end`. Values come from each node's own endpoint (`GET /health`, `GET /metrics`), polled
every `STREAM_ENGINE_POLL_MS` from `STREAM_CORE_NODE_ENDPOINTS` and `STREAM_ME_NODE_ENDPOINTS`
(`<memberId>@<host>:<port>`, an IPv6 host in brackets); the port is the member's HTTP endpoint, `CLUSTER_PORT_BASE + nodeId x CLUSTER_PORT_STRIDE + 6` (with the default stride 0, one member per host, every core member serves 9306 and every matching engine member 9006 under the default bases 9300 and 9000; members sharing a host with stride 100 serve 9306/9406/9506 and 9006/9106/9206); an unset list leaves that block null. A whole round,
name lookups included, ends by `STREAM_ENGINE_POLL_TIMEOUT_MS`, which must be below the poll interval (boot
refuses otherwise, exit 78). A node that does not answer is `unreachable` with null values; a follower's row
always comes from that follower. The leader is the live node (`/health` 200) that reports itself leader.
`behindBytes` and `bridge.entriesBehind` compare two answers sampled at different instants, so they can
briefly read negative. The snapshot block reads `<prefix>snapshot_last_log_position` and
`<prefix>snapshot_state_hash` (prefix `core_` or `match_`); the hash is a CRC32C of the snapshot payload, taken
only when it is all digits, and nodes that report one hash at one position read `matched`. A node that cannot
name its hash omits the series. A core member in shadow mode writes a stub, which has no hash: there the images
two producers wrote at one position are compared (`core_snapshot_images_position`, `core_snapshot_image_digest`).
The last election's time is the leader's `<prefix>cluster_role_since_ms`. `version` and `buildCommit` come from the `version=` and `build=` tokens at the
end of `/health` (`commit=` stays the commit log position); an engine build without them shows null, and a
build without a release stamp shows `unknown`. Fields no node supplies are null and render as a dash: entries
behind, election duration, first entry position, order entry reopened. Each instance
makes 2 x nodes HTTP requests per poll and adds nothing to the cluster log.

A node's row can also say what machine it runs on, so that timings are read against the hardware. Set
`STREAM_CORE_NODE_MACHINES` and `STREAM_ME_NODE_MACHINES` (both unset by default) to
`<memberId>@<type>;<vcpu>;<memoryMiB>;<zone>[,...]`, for example
`0@e2-standard-2;2;8192;europe-west1-b,1@e2-standard-2;2;8192;europe-west1-c`. A part may be empty (unknown), but there
are always three semicolons and at least one known part. `type` and `zone` take 1 to 63 of `[A-Za-z0-9._-]`, `vcpu` 1 to
4096, `memoryMiB` 1 to 67108864. A malformed value, a member id named twice or one the matching `_NODE_ENDPOINTS` does
not list stops the process at boot (exit 78); a listed node without an entry has `machine` null. The values are
configured, not measured. **Setting them makes them public**: the `engine` frame goes to anonymous connections too, so
anyone who can open the stream can read them. Addresses and host names are never part of the frame.

During an update of a cluster, whoever runs it can say so on every instance's admin bind, so that viewers can tell planned
work from a failure: `PUT /maintenance/core` (or `/maintenance/matchingEngine`) with `{"nodeId":1,"ttlSeconds":90}`,
`nodeId` null while no node is away for it, sent again before the time is over, and `DELETE` at the end. The frame then
carries `"maintenance":{"nodeId":1,"sinceUs":...}` in that cluster's block, else `"maintenance":null`. It hides nothing
else. Answers and bounds: `docs/api.md`, section 8.

New settings with defaults: `STREAM_REQUEST_TIMEOUT_MS` 5000, `STREAM_WS_MAX_MESSAGE_BYTES` 65536,
`STREAM_PG_QUEUE` 64, `STREAM_PG_STATEMENT_TIMEOUT_MS` 2000, `STREAM_PG_RETRY_MS` 1000,
`STREAM_WS_SEND_BUFFER_BYTES` (default: the OS buffer), `STREAM_ENGINE_POLL_MS` 1000,
`STREAM_ENGINE_POLL_TIMEOUT_MS` 500, `STREAM_ENGINE_FRAME_MIN_MS` 1000, `STREAM_ENGINE_MAX_BODY_BYTES` 1048576.

PRs and pushes to main run three test jobs: `make test` (also `make fast`) checks packaging, schema IDs, dependency locks and C++ latency histograms; `sanitizers` builds and runs the unit tests under ASan and UBSan; `t1-build` builds the programs and runs two short T1 cases, `it.rest.embedded` and `it.fills_gap.external`. The full build with its integration tests and all T1 cases run daily, manually and on PRs labelled `full-ci` before the next push. A release or an Edge package needs a green daily or manual run of its commit. A red daily run opens an issue, and the next green one closes it. Locally, `make full BUILD_DIR=build` builds and runs the tests enabled in that CMake configuration.

Run T1 with `ctest -L t1` after configuring `-DGW_IT_CORE_JAR`, `-DGW_IT_PROBE_JAR` and `-DGW_IT_AERON_ALL_JAR`. In full CI (jobs
`t1-build` and `t1`): the core jar is built at the commit of `tests/it/t1-inputs.lock` (a core main commit whose
`money-schema.xml` is the `money_schema_blob` of `dependencies.lock`; CI checks both) and checked by sha256, CoreProbe
is compiled from its pinned source, and the cases are split over runners by `tests/it/t1_shards.py`. The money schema
is pinned by content (`money_schema_blob`, `money_schema_sha256`), never by a commit that has to stay on a branch. On a
money schema repin, `scripts/repin-cluster-tools.sh` moves `core_jar_ref` to the first core main commit with the new
blob and empties `core_jar_sha256`, and prints how to pin it: build the jar at that commit, or push and take the
sha256 the t1-build job prints before it fails on the empty pin. `GW_IT_STREAM_CONNECTIONS` sets the storm
size (default 2000). Each T1 case takes its own block of GW_IT_PORT_SPAN (300) ports from GW_IT_PORT_BASE (8600), all below the usual Linux ephemeral range (configure warns about a block that reaches this host's range); a control test build of oe-projector for a fixture slot is configured with -DOE_PROJECTOR_CONTROL=<PROJ_NC_...> and installs oe-projector alone, and
`it.stream` fails at start if a core node's endpoint does not answer.

## History projector (`oe-projector`)

`oe-projector` is the history projector, the only process that writes the order history. It follows the core's order journal from the member archives over the network and writes the relations in `sql/history_projection.sql`, which also holds what the retention delete needs (its indexes, the function, the pruner role). At boot it applies that file to an empty database, in one transaction under a transaction-scoped advisory lock, and records it in `oe_projection_schema` as version 1 with the sha256 of the file. A database that records exactly that is used as it is. Any other record (another sha256, another version, a second row), or the relations without the record, is refused (exit 78): there is no upgrade in place; a database of another schema is recreated and rebuilt from the journal. The schema runs under `HISTORY_PROJECTOR_PG_SCHEMA_TIMEOUT_MS` (600000). `/health` shows `schema.state` (`applied`, `present`). The read relations are views with the exact names and types of `sql/history_read_contract_v1.sql`, so the history reads above keep working.

**Retention.** The retention delete never moves the cursor, and the projector writes only the record after it, so a removed order is never written again. A record at or below the cursor that a source delivers again (a read from the start of a journal) is compared with the stored bytes; one of a removed order has none, and counts as a pruned skip (`prunedSkips`, `projector_pruned_skips_total`) instead of a conflict, as does a record below the start of the history (see below). Any other missing row is still a conflict.

**Single writer.** N copies run on N hosts. One holds a lease in `oe_projection_state` (`writer_token`, `lease_until`, on the database clock). Every write transaction ends with `UPDATE ... WHERE writer_token = <mine>`; zero rows rolls back and the copy becomes a standby. A standby polls every `HISTORY_PROJECTOR_LEASE_POLL_MS` and holds no replay and no session. A clean stop drops the replays first, then releases the lease.

The writer treats its lease as held until the lease less one renewal interval (2/3 of `HISTORY_PROJECTOR_LEASE_MS`), counted from when its last confirming statement was sent, so it stops acting as the writer before the database can give the lease to another copy, even when a COMMIT is slow. `HISTORY_PROJECTOR_PG_STATEMENT_TIMEOUT_MS` must be below a third of the lease (default 3000 with the 10000 lease). An idle-in-transaction timeout above the lease is accepted with a WARN: the fence still stops a stopped writer, but a takeover can then wait that long. Through a transaction-mode pooler the session `SET` of `idle_in_transaction_session_timeout` is not kept: set it on the projector's role (`ALTER ROLE ... SET idle_in_transaction_session_timeout = ...`) or on the server. The fence does not depend on it. The default lease (10 s) equals the default driver timeout (10 s), so a writer paused past its lease usually exits 70 on resume rather than stepping down; both outcomes are safe.

**Following the journal.** `oe-projector` follows the core's order journal over the network: archive control and replay from `HISTORY_PROJECTOR_JOURNAL_ARCHIVES`, the cluster session (`_CLUSTER_MEMBERS`, `_CORE_INGRESS_CHANNEL`, `_CORE_RESPONSE_CHANNEL`) for the genesisId and the head, and each member's node endpoint (`_JOURNAL_NODE_ENDPOINTS`, one per archive or `-`) for its role and reader replay budget. It reads a follower's archive; the leader's archive is read only when every other source is unreachable, marked, or at its replay budget, never because a follower is backing off. It holds one replay at a time, recorded in `oe_projection_replay` before it is read. A clean stop closes the subscription and removes its row. After a crash the next writer clears the old inventory in its fenced startup transaction. Aeron reclaims the replay when the receiver disappears. An external driver may keep the subscription alive until its client timeout expires, so allow spare replay capacity for failover. The reader never sends a stop request for a recorded session. For the budget, set `CORE_ARCHIVE_REPLAY_PROBE_STREAM` on the members to the projector's `_REPLAY_STREAM`.

A member that lost the end of its log writes those events again, and its older recording still holds what never happened. So every recording of the order journal says with which event it starts (the `alias` of its channel, `coj.v1.s<first event>.g<genesis>`), and the projector reads an older recording only below the start of the newer one. A member whose newest recording is stopped, or one of whose recordings does not say where it starts, gives nothing until that is known: `/health` shows `waiting <why>` for that source, another one is read, and it is asked again after the back-off. An event stored before the core lost it is found when the newer recording is read over it: the two differ, PAYLOAD_CONFLICT. The gauge `conflicted_sources` (`follow.conflictedSources` in `/health`) counts the sources that differ, also while no halt is set because another source is still to be read.

A source that lacks records (a hole, or recordings starting above 1 after a wipe) is marked and another source fills the range; the projection never starts at the first record a source happens to hold. A source re-reading history the projection already holds counts as delivering; BEHIND measures the lag from the highest sequence of the read that the writer verified or applied. Records at or below the cursor are compared byte for byte; a difference marks that source, and PAYLOAD_CONFLICT halts only when no source agrees. The writer applies only the record after its cursor; anything else fails the batch and the projection reloads from the database. Records of another genesis, or of epoch 0, are never applied. A gap no source can fill is GAP; another genesis is EPOCH_MISMATCH; a record it cannot name is SCHEMA. None of these is a latch, and each is shown in `/health` and in the state row.

`_DUTY_WATCHDOG_MS` defaults to 10000, above `_ARCHIVE_TIMEOUT_MS` (5000); a watchdog at or below the archive timeout is accepted with a WARN. Other settings: `_NODE_FRESH_MS` 3000, `_NODE_FIRST_ROUND_MS` 3000, `_SESSION_MAX_INFLIGHT` 64, `_QUERY_RATE_COUNT` 100, `_QUERY_RATE_PERIOD_MS` 1000, `_QUERY_BURST` 200. Building it needs cluster-tools with `WITH_BRIDGE` (`scripts/build-cluster-tools.sh` does this) and the core feed harness jar, downloaded from the core repository's releases or given as `CT_FEED_HARNESS_JAR`.

**Beat.** The projector writes `beat_at` only when it has applied the core's head as its probe answered it, for its own genesis, with no halt: beat_at is the database clock less the time since that probe was sent. Behind, halted, cut off or of another genesis: no beat, `/ready` false. `/health` shows `lagMs` (beat age) and the beat counts.

**Rebuild.** `oe-projector --rebuild` waits for the lease, then in one transaction resets the state row and truncates every base table. History answers 503 until the projection beats again. It waits at most `HISTORY_PROJECTOR_REBUILD_LOCK_TIMEOUT_MS` behind open history reads; past that it changes nothing and exits 75 (run it again). A history that is not empty is emptied only while the members' journals still hold all of it: the command asks every configured archive first, and refuses (65) when the journals begin above the history's first record. Exit codes: 0 done, 65 refused, 75 stopped, not committed or a member did not answer (safe to repeat), 78 config.

**A history that begins later.** The projection never begins in the middle by itself: on an empty database, when no member holds record 1, it stops with GAP. `oe-projector --journal-heads` prints where the journals begin, over all members and for each (`{"genesisId", "firstSeq", "firstTimeUs", "heads":[...]}`). `oe-projector --begin-at <firstSeq> --reason "<why>"` then starts the history there. It asks every member again, takes only the first record they really still hold, only on an empty history, and only once; anything else is refused (65) and changes nothing. The start is kept in `oe_projection_start` and shown wherever the history is: `historyStart` in `/health`, `projector_history_first_seq`, `first_event_seq` and `first_at_us` of `gateway_history_heartbeat_v1`, and `asOf.completeFrom` of every history answer. A member that comes back with older records does not change it: they are counted skips. A hole above the start is GAP as before. Only a rebuild removes the start, together with every row.

**What is on disk.** `applied_seq` is the committed cursor. `projector_durable_seq` (`pg.durableSeq` in `/health`) is the highest record known to be on the database server's disk, with every one before it. Each transaction reads for itself whether its COMMIT is durable when it answers: `fsync` and `full_page_writes` on, `synchronous_commit` not off (`projector_pg_commits_durable`, `pg.commitsDurable`). The projector raises `synchronous_commit` for its session when a role or a database switches it off. Both are absent until a transaction of this copy has read them. `oe-marketdata` reports the same for its cursor: `md_durable_journal_seq` and `md_pg_commits_durable` (`trades.history` in `/health`). Neither covers a failover to a standby database that had not received the last commits.

**Settings.** All settings use the `HISTORY_PROJECTOR_` prefix and are listed with their defaults in `projector/ProjectorSettings.h`. Both driver modes are supported. `/health`, `/ready` (with `"role"`) and `/metrics` (`projector_`) are served on `HISTORY_PROJECTOR_ADMIN_BIND`. Threads: `pj-duty`, `pj-pg`, `pj-admin`.

**Tests.** `projector` and `projector.*` (no database), `pg.projector.*` (a PostgreSQL container, `GW_PG_TESTS=ON`) and `it.projector.*` (T1, with a core).

## Footprint

Idle, defaults, no session yet: an embedded driver holds about 48 MB in its driver directory (`cnc.dat`
47 MB, an Aeron default, plus `loss-report.dat` 1 MB); the process RSS is about 56 MB embedded and 6.5 MB
external. Session terms come on top of that. These are measurements, not limits.

## License

Apache License 2.0. See `LICENSE` and `NOTICE`.
