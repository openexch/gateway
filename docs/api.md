# Open Exchange gateway API (v2)

This document describes the public API of the three processes that serve clients:

- `oe-gateway` serves REST under `/api/v2` on the loopback-only `GATEWAY_HTTP_BIND` backend.
- `oe-stream` serves the user stream over WebSocket at `/ws/v2` on the loopback-only `STREAM_WS_BIND` backend.
- `oe-marketdata` serves public market data, with no credential, at `/ws` and `/api/candles` on `MD_PUBLIC_BIND`
  (section 9). Sections 1 to 7 are about the other two.

Public clients must use HTTPS and WSS through a TLS terminator on the same host. The listeners are plaintext. For `oe-gateway` and
`oe-stream` startup refuses wildcard or non-loopback binds, and the proxy-to-backend hop therefore remains inside the host.

Every per-source quota and budget below belongs to the client, not to the terminator. Each process therefore names
its proxies: `GATEWAY_TRUSTED_PROXIES` and `STREAM_TRUSTED_PROXIES` (IP addresses or CIDR blocks, usually `127.0.0.1`)
are required and have no default, and `none` is refused, since a loopback listener's peer is always a proxy. The
terminator must replace or append `X-Forwarded-For` (`GATEWAY_CLIENT_IP_HEADER`, `STREAM_CLIENT_IP_HEADER`) with the
client's address on every request and WebSocket upgrade. The source of a request is the right-most address of that
header that is not itself a trusted proxy; a header from a peer outside the list is never read.

`oe-gateway` and `oe-stream` also serve `/health`, `/ready` and `/metrics` on their admin bind (`GATEWAY_ADMIN_BIND`,
`STREAM_ADMIN_BIND`), and `oe-stream` takes maintenance notices there (section 8). These are operator endpoints and are
never served on the public bind.

Every size, rate, bound and timeout named below is a setting with a default. A deployment can change it, and `/health`
on the admin bind lists every setting in force with its source. The values in this document are the defaults.

## 1. Conventions

- **JSON only.** A request body must be one JSON object sent with `Content-Type: application/json`. The header is
  sent once; `charset=utf-8` is the one parameter it takes. A repeated Content-Type, another charset or any other
  parameter is 400 `VALIDATION`. A number that no double holds (`1e400`) is refused as invalid JSON. Responses with a
  body are `application/json` and carry `Cache-Control: no-store`.
- **Money** is a decimal string with at most 8 fraction digits, no sign and no exponent, for example `"65000.5"` or
  `"0.00000001"`. A JSON number is refused. Responses print money without trailing zeros (`"1"`, `"0.25"`).
- **Ids** (`orderId`, `marketId`, `assetId`, `userId`, `tradeId`, `meOrderId`) are decimal strings of integers, with no
  sign and no leading zero.
- **Times** (`acceptedAt`, `createdAt`, `updatedAt`, `executedAt`, `expiresAt`, `at`; the market data `timestamp` and candle `time`; the
  engine frame `atUs`) are JSON integers, epoch microseconds (about 1.8 x 10^15, below 2^53, so exact in a JavaScript
  number). A cluster time is the engine's own value, never rounded; a sent `expiresAt` reaches the core unchanged.
  A sent time must lie between 1000000000000000 (2001-09-09) and 9007199254740991 (2^53 - 1): below is seconds or
  milliseconds, above is nanoseconds; either is refused with 400 `VALIDATION`.
  Durations and settings keep their own units: a name ending in `Ms` or `_MS` is milliseconds.
- **Sequence numbers and log positions** (`eventSeq`, `asOf.logPosition`) are JSON integers.
- **Strict input.** Every input takes an exact field set. A body field, query parameter or client frame key that the
  route does not name is refused with 400 `VALIDATION`, naming it, even when every expected field is present; a
  required field that is missing is refused the same way. A key named twice in one JSON object, at any depth
  (`{"username":"a","username":"b"}`), is refused (`a field is repeated`, detail `field 'username' is given twice`;
  on a WebSocket, an `error` frame), never read as the first or the last value. `GET`, `DELETE` and the `OPTIONS`
  preflight take no body: a body is 400 `this request takes no body`. An old client's `orderType` is never silently
  ignored.
- **No request names a user.** A `userId` or `user_id` key anywhere in a body (at any depth), in a query string or in a
  WebSocket client frame is refused. The authenticated credential decides the user and nothing else does.
- **No credential in a URL.** Query parameters named `token`, `access_token`, `apikey`, `api_key`, `api-key`, `jwt`,
  `authorization` or `bearer` (any case) are refused with 400. The user stream refuses any query string.
- **CORS.** Only origins listed in `GATEWAY_CORS_ORIGINS` (default: none) get `Access-Control-Allow-Origin`. A
  preflight (`OPTIONS`) from a listed origin answers 204 with `Access-Control-Allow-Methods: GET, POST, PUT, DELETE`,
  `Access-Control-Allow-Headers: Authorization, Content-Type, Idempotency-Key, X-API-Key` and
  `Access-Control-Max-Age: 600`; from any other origin it answers 403 `FORBIDDEN` "origin not allowed". Every answer
  to a listed origin also carries `Access-Control-Expose-Headers: Retry-After`, so a browser can read the Retry-After
  of a 429 or 503.
- **Order of checks.** A request is validated (query, body, fields, order shape, `Idempotency-Key`) before its
  credential is checked. A malformed request therefore answers 400 even without a credential.

### 1.1 Error body

Every error answer has this body:

```json
{"error":"rejected by the core","code":"REJECTED","reason":"INSUFFICIENT_FUNDS","detail":null,"keyFinal":true}
```

| Field | Meaning |
|---|---|
| `error` | Human text. Stable per case (listed in section 4), but match on `code`, not on this text. |
| `code` | The machine code (table below). |
| `reason` | The core's reject reason when the core decided, else `null`. `OTHER`: a reason this gateway does not know. |
| `detail` | More text or `null`: which field, which setting, what to do next. |
| `retryAfterMs` | Only on 503 `START_CHECK`: the milliseconds to wait before the request is sent again. `Retry-After` counts whole seconds and cannot say less than 1. |
| `keyFinal` | `true` only on a core reject of a request that carried an `Idempotency-Key`, when the core stored that decision under the key: a retry with the same key gets the same answer until the idempotence window ends, so a new attempt needs a new key. `false` everywhere else: a retry with the same key is evaluated again. |

Every 429 and every 503 from `oe-gateway` carries `Retry-After` in whole seconds (rounded up, at least 1), except the 503
`CORE_BEHIND`, `MATCH_BEHIND` and `EXCHANGE_PAUSED`, `EXCHANGE_FULL` for open orders or users, the 503 with reason `OTHER`, and a deposit refused with `LIMITS_MISSING`: nobody can say when those end; and
`EXCHANGE_CLOSED`, which does not end. A 401 carries `WWW-Authenticate: Bearer`. A 405 carries `Allow`.

### 1.2 Codes

| HTTP | `code` | Meaning |
|---|---|---|
| 400 | `VALIDATION` | Shape errors: bad JSON, unknown field or parameter, bad money or id form, order shape, bad cursor, unknown `assetId` on deposit or withdraw. Also core rejects `MISSING_REQUEST_ID`, `UNSUPPORTED_FLAGS`, `UNSUPPORTED_TIF`. |
| 400 | `MISSING_IDEMPOTENCY_KEY` | A route that needs `Idempotency-Key` did not get one. |
| 401 | `UNAUTHORIZED` | Missing, unknown, expired or malformed credential; credential of a mode that is off; two credentials. |
| 403 | `FORBIDDEN` | The core refused this gateway's session class (`UNAUTHORIZED_CLASS`), or its credential may not act for the user (`NOT_OWNER` to a request that names no order); both are deployment errors, or a CORS preflight from an unlisted origin. |
| 403 | `ACCOUNT_LOCKED` | The exchange blocked this account's new orders (a create or an amend) or its withdrawals. Nothing was recorded; the same request with the same `Idempotency-Key` works once the block is lifted. Cancels and deposits are always taken, and open orders stay. |
| 404 | `NOT_FOUND` | No such route; an order that is unknown or not yours (one answer for both, reason `UNKNOWN_ORDER`); core `UNKNOWN_MARKET`. |
| 404 | `FEATURE_DISABLED` | Register and login without `demo` auth; logout of a non-demo credential; deposit and withdraw with the treasury lane off. |
| 405 | `METHOD_NOT_ALLOWED` | The path exists with other methods. |
| 409 | `CONFLICT` | Username taken; core `REQUEST_ID_PAYLOAD_MISMATCH`, `DUPLICATE_CLIENT_ORDER_ID`, `NOT_OPEN`, `AMEND_PENDING`, `EXPIRED`; money `REQUEST_ID_MISMATCH`. |
| 413 | `VALIDATION` | Request body above `GATEWAY_MAX_BODY_BYTES` (65536). The connection is closed. |
| 422 | `REJECTED` | A business rule of the core refused the request (section 4.4), or a faucet amount above its cap. |
| 429 | `RATE_LIMITED` | A gateway budget is spent, or the core answered `RATE_LIMIT`. |
| 431 | `VALIDATION` | Header block above `GATEWAY_MAX_HEADER_BYTES` (8192). The connection is closed. |
| 500 | `INTERNAL` | A gateway defect or a core answer that cannot reach a gateway. Generic text; the cause is in the gateway log. |
| 503 | `ADMISSION_CLOSED` | The core's admission gate is closed (`GATE_CLOSED`) or a circuit breaker tripped (`CIRCUIT_BREAKER`). Also any request the exchange refused for a reason this gateway does not know (reason `OTHER`). |
| 503 | `EXCHANGE_PAUSED` | The exchange is paused as a whole: it takes no order, no amend, no cancel, no deposit and no withdrawal. Nothing was recorded and open orders stay as they are. Send the same request again, with the same `Idempotency-Key`, when it is open. Reads and streams go on. No `Retry-After`. |
| 503 | `EXCHANGE_CLOSED` | This exchange has closed for good and takes none of those requests ever again. Nothing was recorded. Do not send the request here again. No `Retry-After`. |
| 503 | `EXCHANGE_FULL` | The exchange has no room for the request (section 3). Nothing was recorded, and the same request can be sent again with the same `Idempotency-Key`. With `Retry-After`, room comes back by itself: wait and send again. Without it, waiting alone does not help: the exchange holds as many open orders or users as its operator allows. A cancel never gets this answer. |
| 503 | `START_CHECK` | The exchange is checking itself after a restart. New orders, deposits and withdrawals wait: the create, amend, deposit or withdrawal was not taken. This is not a final answer. Nothing was recorded or booked: send the same request again after `retryAfterMs`, with the same `Idempotency-Key` and the same `clientOrderId`; it is not a duplicate and is carried out once. The check normally ends within milliseconds and can take longer; the body names the wait in `retryAfterMs`. |
| 503 | `CORE_BEHIND` | The core found that it is behind its matching engine or its money database. Creates, amends, deposits and withdrawals are refused and nothing is recorded or booked for them. Sending again does not help: it stays so until an operator has acted. No `Retry-After`. |
| 503 | `MATCH_BEHIND` | The matching engine is behind the core. Creates and amends are refused and nothing is recorded for them. No `Retry-After`. |
| 503 | `NO_MATCHING` | Matching is not available, so the exchange takes no new orders and no amends. Nothing was placed or changed: send the same request again after `Retry-After`, with the same `Idempotency-Key`. Cancels, reads and withdrawals keep working; a cancel of an order in the book is confirmed once matching is back. |
| 503 | `CORE_UNAVAILABLE` | No registered core session before the deadline (nothing was sent), or the core config is not loaded yet. |
| 503 | `OVERLOADED` | The gateway's command ring, request table or query budget is full. Nothing was sent. |
| 503 | `AUTH_UNAVAILABLE` | The users store cannot answer and no cached answer is usable. |
| 503 | `AUTH_BUSY` | The password hashing queue or the users store queue is full. |
| 503 | `REGISTRATION_FULL` | The exchange takes no new accounts: every userId is given out. Existing users are not affected. No `Retry-After`. |
| 503 | `REGISTRATION_UNAVAILABLE` | The user record cannot be written ([user-record.md](user-record.md)). No account was made. |
| 503 | `REGISTRATION_UNCONFIRMED` | The registration was not confirmed: the account may exist. It cannot log in before the gateway has finished it. |
| 503 | `IDENTITY_STORE_INCONSISTENT` | Registration refused: the users store handed out a userId the core already knows. |
| 503 | `HISTORY_UNAVAILABLE` | The history projection cannot answer, or an order is not projected yet. |
| 503 | `HISTORY_BUSY` | Too many history reads at once (balance movements included). |
| 503 | `MOVEMENTS_UNAVAILABLE` | Balance movements are not served: this gateway does not read the money database, or that database cannot answer now. |
| 504 | `OUTCOME_UNKNOWN` | The command was offered to the core and no answer came before `GATEWAY_REQUEST_TIMEOUT_MS` (5000), or it was offered again after a session loss and only the last offer is known to have failed. It may have been applied. |

## 2. Authentication

`GATEWAY_AUTH_MODES` (and `STREAM_AUTH_MODES` for `oe-stream`, which must be given the same list) enables one or more
modes. There is no default; the process does not start without the list and the material each mode needs.

| Mode | Credential | Setup | Resolves to |
|---|---|---|---|
| `api-key` | `X-API-Key: <key>` | `GATEWAY_API_KEYS_FILE`: lines `key:userId` (`#` comments, blank lines ignored). A key is 16 or more visible ASCII characters without `:`. Compared in constant time. | the file's userId |
| `jwt` | `Authorization: Bearer <header.payload.signature>` | `GATEWAY_JWT_SECRET_FILE` (HS256 secret, at least 32 bytes) | `sub` |
| `demo` | `Authorization: Bearer <token>` | `GATEWAY_PG_URL` (users store). Tokens come from register and login. | the users row |
| `dev` | `Authorization: Bearer dev:<userId>` | Only with `GATEWAY_ALLOW_DEV_AUTH=1`; refused at boot otherwise. Never in production. | `<userId>` |

Rules:

- Exactly one credential per request. `Authorization` and `X-API-Key` together, or either header repeated, is 401.
- The `Authorization` scheme must be `Bearer` (case-insensitive) followed by a non-empty token of visible ASCII
  characters.
- A bearer token that starts with `dev:` is judged as a dev token only; a token that contains a `.` is judged as a JWT
  only (no fall-through to demo); any other bearer token is a demo token.
- JWT: the header is exactly `{"alg":"HS256","typ":"JWT"}` (both members, no other: `crit`, `kid`, `jku`, `cty` and
  every other member are refused, `BAD_HEADER`). The payload takes `sub`, `exp`, `nbf` and `iat` and nothing else
  (`aud`, `iss`, `jti` or any other claim is `UNKNOWN_CLAIM`): `exp` is required and must be in the future; `nbf`, when
  present, must not be in the future; `iat`, when present, must be a NumericDate and decides nothing; `sub` must be a
  string holding a positive decimal integer (no leading zero, at most int64). A member named twice in the header or the
  payload is `MALFORMED`.
- Demo tokens are opaque (43 characters of base64url, 32 random bytes), stored only as their SHA-256, one per user.
  Login rotates the token, logout clears it. A looked-up token is cached for `GATEWAY_TOKEN_CACHE_TTL_MS` (5000, never
  above `GATEWAY_TOKEN_STALE_MS`: refused at start); a logout through another gateway instance takes effect here when
  that cache entry expires. When the users store cannot answer, a token that was valid keeps being served for up to `GATEWAY_TOKEN_STALE_MS` (30000, at most 60000) after
  its last confirmation (counted from when the store was asked, not from when it answered), then the answer is 503 `AUTH_UNAVAILABLE`, never 401. A token logged out on another
  instance therefore stops working here within that time, also while the store cannot answer.
  An open stream connection (section 5) follows the same bounds: its token is checked again within every
  `GATEWAY_TOKEN_CACHE_TTL_MS` while frames go on (one check per token for all its connections), a token the store answers is logged out or rotated closes them at once
  (1008 `AUTH_REVOKED`), and a store that does not answer is asked again until the last confirmation is
  `GATEWAY_TOKEN_STALE_MS` old (1013 `AUTH_UNAVAILABLE`).
- A bearer token the gateway has not cached costs a users-store lookup and takes a token of a per-source budget,
  `GATEWAY_TOKEN_LOOKUP_RATE` (60/min) with `GATEWAY_TOKEN_LOOKUP_BURST` (20); spent is 429 `RATE_LIMITED`. At most
  `GATEWAY_TOKEN_LOOKUP_INFLIGHT` (default half of `GATEWAY_PG_QUEUE`, so 32) such lookups wait at once; above that is
  503 `AUTH_BUSY`.

401 `detail` strings (the `error` is "unauthorized"; a failed login says "invalid username or password", with no `detail`):

| `detail` | Cause |
|---|---|
| `no credential (Authorization: Bearer <token> or X-API-Key)` | none sent |
| `two credentials (Authorization and X-API-Key): send one` | both headers |
| `a credential header is repeated` | a header given twice |
| `the Authorization scheme must be Bearer` | other scheme |
| `empty or malformed bearer token` | empty token or invisible characters |
| `api-key authentication is not enabled` / `jwt authentication is not enabled` / `dev authentication is not enabled` | mode off |
| `unknown API key` | key not in the file |
| `dev:<userId> needs a positive integer` | bad dev token |
| `jwt refused: <VERDICT>` | `MALFORMED`, `BAD_HEADER`, `BAD_SIGNATURE`, `MISSING_EXP`, `EXPIRED`, `NOT_YET_VALID`, `BAD_SUBJECT`, `UNKNOWN_CLAIM` |
| `unknown bearer token` | demo mode off, or no users store |
| `unknown or expired bearer token` | the users store does not know the token |

### 2.1 Register, login, logout, me

These four routes exist in every mode. Register and login need `demo` in the mode list; without it they answer 404
`FEATURE_DISABLED`.

Register and login take `{username, password}`. `username` is 3 to 20 characters `a-z`, `0-9`, `_`; `password` is 6 or
more characters. Passwords are hashed with PBKDF2-SHA256 (`GATEWAY_PBKDF2_ITERATIONS`, 600000) on a bounded pool
(`GATEWAY_HASH_THREADS` 1, `GATEWAY_HASH_QUEUE` 32). Both routes are rate limited globally (`GATEWAY_REGISTER_RATE`
1/s burst `GATEWAY_REGISTER_BURST` 5; `GATEWAY_LOGIN_RATE` 10/s burst `GATEWAY_LOGIN_BURST` 20) and per source address
(`GATEWAY_AUTH_SOURCE_RATE` 10/min burst `GATEWAY_AUTH_SOURCE_BURST` 10, register and login together). The source is the
socket peer unless the peer is inside `GATEWAY_TRUSTED_PROXIES` (required, see the top of this document); then it is
the right-most address of `GATEWAY_CLIENT_IP_HEADER` (`X-Forwarded-For`) that is not itself a trusted proxy. IPv6 sources share a budget per
`GATEWAY_SOURCE_IPV6_PREFIX` (64) bits.

#### POST /api/v2/auth/register

```http
POST /api/v2/auth/register
Content-Type: application/json

{"username":"alice_01","password":"correct horse"}
```

201:

```json
{"userId":"1007","username":"alice_01","token":"q3W0mB8x...43 chars...","funded":true}
```

`funded` is `true` when at least one registration deposit was configured and every such deposit was acknowledged (section 7). Both manual modes and the default off mode always return `false`.

Before the user row is written, the gateway asks the core whether the new userId already exists. If it does, nothing is
written or funded and the answer is 503 `IDENTITY_STORE_INCONSISTENT` with `Retry-After: 60`.

| Status | code | error |
|---|---|---|
| 400 | `VALIDATION` | `invalid username` (detail `username must be a string of 3 to 20 characters a-z, 0-9 or _`), `invalid password` (detail `password must be a string of 6 or more characters`), and the body errors of 4.1 |
| 404 | `FEATURE_DISABLED` | `registration is not enabled` |
| 409 | `CONFLICT` | `username taken` |
| 429 | `RATE_LIMITED` | `too many requests` |
| 500 | `INTERNAL` | `internal error` |
| 503 | `AUTH_BUSY` | `too many logins and registrations at once`, `the users store queue is full` |
| 503 | `AUTH_UNAVAILABLE` | `the users store cannot answer` |
| 503 | `REGISTRATION_FULL` | `this exchange takes no new accounts: every place is taken` (no `Retry-After`) |
| 503 | `REGISTRATION_UNAVAILABLE` | `registration is not available now: no account was made` (`Retry-After: 60`; only with `GATEWAY_USER_RECORD_DIR`) |
| 503 | `REGISTRATION_UNCONFIRMED` | `the registration is not confirmed: log in with this username and password in a minute, and register again if the login is refused` (`Retry-After: 60`; only with `GATEWAY_USER_RECORD_DIR`) |
| 503 | `IDENTITY_STORE_INCONSISTENT` | `registration is unavailable: the users store is behind the core` |
| 503 | `CORE_UNAVAILABLE`, `OVERLOADED` | `the core session is not available`, `the gateway is overloaded` |
| 504 | `OUTCOME_UNKNOWN` | `the core did not answer in time` (detail `nothing was written; retry the request`) |

#### POST /api/v2/auth/login

Same body. 200:

```json
{"userId":"1007","username":"alice_01","token":"Hk2v...43 chars..."}
```

Errors: 400 as register; 401 `UNAUTHORIZED` `invalid username or password` (an unknown username costs the same
hashing time as a wrong password); 404 `FEATURE_DISABLED` `login is not enabled`; 429; 500; 503 `AUTH_BUSY` and
`AUTH_UNAVAILABLE`; 503 `REGISTRATION_UNCONFIRMED` for an account whose registration is not finished yet. Login does not
ask the core.

#### POST /api/v2/auth/logout

No body (a body is 400 `logout takes no body`). Needs a demo credential. 204 with no body. A non-demo credential is 404
`FEATURE_DISABLED` `logout applies to demo tokens only`. Errors: section 2, 503 `AUTH_BUSY`, `AUTH_UNAVAILABLE`.

#### GET /api/v2/auth/me

200 `{"userId":"1007","username":"alice_01"}`. `username` is `null` for `api-key`, `jwt` and `dev` credentials.

## 3. Idempotency

`Idempotency-Key` makes a write safe to retry.

- **Form.** A UUID (used as its 128 bits) or 1 to 64 visible ASCII characters (`0x21` to `0x7E`; the first 16 bytes of
  their SHA-256 are used). The nil UUID, and any key that encodes all-zero bits, is refused (400 `VALIDATION` "invalid
  Idempotency-Key"). The header given twice is 400. The gateway never mints a key for a client.
- **Where.** Required on `POST /orders`, `PUT /orders/{orderId}`, `POST /balances/deposit` and
  `POST /balances/withdraw` (missing: 400 `MISSING_IDEMPOTENCY_KEY` "an Idempotency-Key header is required").
  Optional on `DELETE /orders/{orderId}`. Not read by bulk cancel.
- **Scope.** The core remembers a decision per (user, key). Two users can use the same key. One user reusing a key for
  a different request (another command or other fields) gets 409 `CONFLICT` with reason `REQUEST_ID_PAYLOAD_MISMATCH`
  (orders) or `REQUEST_ID_MISMATCH` (deposit, withdraw).
- **Window.** The core keeps a decision for a fixed time, published in `GET /api/v2/status`: `idempotencyWindowMs` for
  orders (create, amend, keyed cancel; 60000 ms, one minute, unless the operator chose another) and
  `moneyIdempotencyWindowMs` for deposits and withdrawals (900000 ms, 15 minutes). Both are replicated core settings (the
  core limits record). After the window the same key is a new request: it can create a second order or move money twice.
- **What a retry returns.**
  - A stored acceptance: the same success status family with `"duplicate": true`. For a create that is 200 instead of
    201. Only `orderId` is authoritative in a duplicate answer: `status` is the order's current status (or
    `PENDING_NEW` with a zero hold when the order is already gone) and `acceptedAt` is the time of the replay.
  - A stored reject: the same error with `"keyFinal": true` (table 4.4). Send a new key for a new attempt.
  - A reject with `"keyFinal": false`: nothing was stored; the same key is evaluated again.
  - `duplicate: true` can appear on a first attempt: the gateway re-offers an in-flight command once after a core
    session loss or leader change, with the same key, and the core replays its stored decision.
- **After a 504 `OUTCOME_UNKNOWN`**, retry with the same key inside the window, never with a new one. The 504 detail
  names the current window: `the command may have been applied: retry with the same Idempotency-Key inside the
  idempotence window (idempotencyWindowMs 60000, also in /api/v2/status); after the window the same key is a new
  request`. For a deposit or a withdrawal it names `moneyIdempotencyWindowMs`.
- **A full exchange.** The operator sets how many keyed requests the exchange remembers at once, how many users it has and
  how many orders can be open. At a limit the answer is 503 `EXCHANGE_FULL` with
  `keyFinal: false`: nothing was recorded, and the same key can be sent again. `Retry-After` says whether waiting helps:
  - `TOO_MANY_PENDING_REQUESTS`, with `Retry-After`: older requests are forgotten as their window ends, so room comes back
    by itself. New orders and amends are refused first; deposits, withdrawals and amends that only reduce an order go on
    for longer.
  - `TOO_MANY_OPEN_ORDERS` (a new order) and `TOO_MANY_USERS` (the first deposit of a new user), without `Retry-After`:
    room comes when open orders end or the operator raises the limit.
  - A cancel is always taken. When there is no room to remember its key it is taken without the key, so a retry with that
    key can get `NOT_OPEN` or `UNKNOWN_ORDER` (the order is no longer open) instead of `"duplicate": true`.

```json
{"error":"the exchange is full and waiting alone makes no room; nothing was recorded, the same request with the same key can be sent again later","code":"EXCHANGE_FULL","reason":"TOO_MANY_OPEN_ORDERS","detail":null,"keyFinal":false}
```

## 4. REST routes

Base path `/api/v2`. Any other path (the old `/api/v1` included) is 404 `NOT_FOUND` "no such route".

| Method | Path | Auth | Key | Rate cost |
|---|---|---|---|---|
| GET | `/markets` | none | | none |
| GET | `/status` | none | | none |
| POST | `/orders` | yes | required | 1 |
| GET | `/orders?marketId=` | yes | | 1 (0 from the read cache) |
| GET | `/orders/{orderId}` | yes | | 1 |
| PUT | `/orders/{orderId}` | yes | required | 1 |
| DELETE | `/orders/{orderId}` | yes | optional | 1 |
| POST | `/orders/cancel` | yes | not read | ids + 1, at most one full bucket |
| GET | `/orders/history` | yes | | 1 |
| GET | `/fills` | yes | | 1 |
| GET | `/orders/{orderId}/trail` | yes | | 1 |
| GET | `/balances` | yes | | 1 (0 from the read cache) |
| GET | `/balances/movements` | yes | | 1 |
| POST | `/balances/deposit` | yes | required | 1 + 1 faucet token |
| POST | `/balances/withdraw` | yes | required | 1 + 1 faucet token |
| POST | `/auth/register`, `/auth/login` | none | | auth budgets (2.1) |
| POST | `/auth/logout` | yes | | none |
| GET | `/auth/me` | yes | | none |

### 4.1 Errors every route can return

| Status | code | error (detail) |
|---|---|---|
| 400 | `VALIDATION` | `unknown query parameter`, `a query parameter is repeated`, `malformed query string`, `a request cannot name a user: the credential decides it`, `a credential is never read from a URL` |
| 400 | `VALIDATION` | Routes without a body (`GET`, `DELETE`, the preflight): `this request takes no body` |
| 400 | `VALIDATION` | Routes with a body: `the body must be JSON` (Content-Type), `the body is not valid JSON`, `the body must be a JSON object`, `unknown field`, `a field is repeated` (detail `field 'x' is given twice`), `invalid field` (detail `field 'x' is required`, `field 'x' must be a string`, `field 'x' must be a decimal string with at most 8 fraction digits (no sign, no exponent), inside the int64 range`, `field 'x' must be a decimal string of an integer from 1`, ...) |
| 401 | `UNAUTHORIZED` | `unauthorized` (section 2) |
| 404 | `NOT_FOUND` | `no such route` |
| 405 | `METHOD_NOT_ALLOWED` | `method not allowed` (detail names the methods) |
| 413, 431 | `VALIDATION` | `request body too large`, `request headers too large` |
| 429 | `RATE_LIMITED` | `too many requests` (detail `the principal's request budget (GATEWAY_PRINCIPAL_RATE) is spent`, or no detail for the token-lookup budget) |
| 503 | `AUTH_UNAVAILABLE`, `AUTH_BUSY` | `the credential cannot be checked now` |

### 4.2 Core outcome errors (routes that ask the core)

| Status | code | error | detail |
|---|---|---|---|
| 504 | `OUTCOME_UNKNOWN` | `the core did not answer in time` | keyed writes: the retry text of section 3; deposit and withdraw add `. The retry also takes a token of the faucet rate (GATEWAY_FAUCET_RATE): a 429 before it carries Retry-After, wait that long and retry with the same key`; unkeyed cancel: `the cancel may have been applied: read the order, or send the cancel again (a cancel of an order that is no longer open answers 404 or 409; send an Idempotency-Key for an exact answer)`; reads: `nothing was changed: retry the read` |
| 503 | `CORE_UNAVAILABLE` | `the core session is not available` | nothing was sent |
| 503 | `CORE_UNAVAILABLE` | `the core config is not loaded yet` | `/markets`, `/balances`, deposit, withdraw |
| 503 | `OVERLOADED` | `the gateway is overloaded` | the command ring, request table (`GATEWAY_MAX_INFLIGHT` 4096) or query budget (`GATEWAY_QUERY_RATE` 100/s, burst 200, per gateway session) is full |
| 500 | `INTERNAL` | `internal error` | |

### 4.3 Core reject mapping

`reason` is the core's name (`EXCHANGE_PAUSED`, `EXCHANGE_CLOSED` and `OTHER` are this API's own). The `error` text follows the status: 400 `invalid request`, 403 `forbidden` (`ACCOUNT_LOCKED`: `new orders and amends are blocked for this account; nothing was recorded, open orders can still be cancelled` or `withdrawals are blocked for this account; nothing was recorded`), 404
`not found`, 409 `conflict`, 422 `rejected by the core`, 429 `too many requests`, 503 `order entry is closed`. Some
503 answers have a text of their own:

| code | `error` |
|---|---|
| `START_CHECK` | `the exchange is checking itself after a restart; new orders and withdrawals wait. Nothing was recorded, send the same request again` |
| `CORE_BEHIND` | `the exchange is closed: its core is behind and an operator has to act; nothing was recorded` |
| `MATCH_BEHIND` | `the exchange is closed: its matching engine is behind; nothing was recorded` |
| `NO_MATCHING` | `the exchange takes no new orders and no amends: matching is not available; nothing was placed or changed, try again shortly` |
| `EXCHANGE_PAUSED` | `the exchange is paused; nothing was recorded, send the same request again when it is open` |
| `EXCHANGE_CLOSED` | `this exchange has closed for good; nothing was recorded, do not send the request here again` |
| `EXCHANGE_FULL` with `Retry-After` | `the exchange is full for a moment; nothing was recorded, room comes back by itself, send the same request again` |
| `EXCHANGE_FULL` without `Retry-After` | `the exchange is full and waiting alone makes no room; nothing was recorded, the same request with the same key can be sent again later` |
| `ADMISSION_CLOSED` with reason `OTHER` | `the exchange did not take the request and gave a reason this gateway does not know; send the same request again later` |

| Core reason | HTTP | code | keyFinal (keyed request) | Retry-After |
|---|---|---|---|---|
| `MISSING_REQUEST_ID`, `UNSUPPORTED_FLAGS`, `UNSUPPORTED_TIF` | 400 | `VALIDATION` | false | |
| `UNAUTHORIZED_CLASS`, `NOT_OWNER` to a request that names no order | 403 | `FORBIDDEN` | false | |
| `ACCOUNT_LOCKED` on a create, an amend or a withdrawal | 403 | `ACCOUNT_LOCKED` | false | |
| `UNKNOWN_ORDER` (also shown for `NOT_OWNER` to a cancel or an amend), `UNKNOWN_MARKET` | 404 | `NOT_FOUND` | false | |
| `REQUEST_ID_PAYLOAD_MISMATCH`, `DUPLICATE_CLIENT_ORDER_ID`, `NOT_OPEN`, `AMEND_PENDING`, `EXPIRED` | 409 | `CONFLICT` | false | |
| `PRICE_OUT_OF_BAND`, `PRICE_OFF_TICK`, `QTY_OFF_LOT` | 422 | `REJECTED` | false | |
| `INSUFFICIENT_FUNDS`, `SIZE_TOO_SMALL`, `SIZE_TOO_LARGE`, `NOTIONAL_TOO_SMALL`, `NOTIONAL_TOO_LARGE`, `PRICE_COLLAR`, `OPEN_ORDER_LIMIT`, `POSITION_LIMIT`, `NO_REFERENCE_PRICE`, `STOP_WOULD_TRIGGER_IMMEDIATELY` | 422 | `REJECTED` | **true** | |
| `INVALID` on a create or amend | 422 | `REJECTED` | **true** | |
| `RATE_LIMIT` | 429 | `RATE_LIMITED` | **true** | 1 s |
| `TOO_MANY_PENDING_REQUESTS` (also on a deposit and a withdrawal, never on a cancel) | 503 | `EXCHANGE_FULL` | false | 1 s |
| `TOO_MANY_OPEN_ORDERS` on a create, `TOO_MANY_USERS` on a deposit | 503 | `EXCHANGE_FULL` | false | none |
| `LIMITS_MISSING` on a deposit: the exchange is not set up yet | 503 | `ADMISSION_CLOSED` | false | none |
| `GATE_CLOSED` (detail `only cancels are taken now: ...` while the gate shows `CANCELS_ONLY`, 4.4) | 503 | `ADMISSION_CLOSED` | false | 1 s |
| `CIRCUIT_BREAKER` | 503 | `ADMISSION_CLOSED` | **true** | 1 s |
| `START_CHECK`, also on a deposit and a withdrawal | 503 | `START_CHECK` | false | 1 s, `retryAfterMs` 10 |
| `CORE_BEHIND`, also on a deposit and a withdrawal | 503 | `CORE_BEHIND` | false | none |
| `MATCH_BEHIND` | 503 | `MATCH_BEHIND` | false | none |
| `NO_MATCHING` | 503 | `NO_MATCHING` | false | 1 s |
| `EXCHANGE_PAUSED`, also on a cancel, a deposit and a withdrawal | 503 | `EXCHANGE_PAUSED` | false | none |
| `EXCHANGE_CLOSED`, also on a cancel, a deposit and a withdrawal | 503 | `EXCHANGE_CLOSED` | false | none |
| `OTHER`: a reason this gateway does not know, on any request | 503 | `ADMISSION_CLOSED` | false | none |
| money `INSUFFICIENT_FUNDS`, `INVALID_AMOUNT`, `BALANCE_OVERFLOW` | 422 | `REJECTED` | false | |
| money `REQUEST_ID_MISMATCH` | 409 | `CONFLICT` | false | |
| any other (`HOLD_FAULT`, the `ME_*` family, `UNKNOWN_HOLD`, ...) | 500 | `INTERNAL` (with `reason`) | false | |

`keyFinal` is never `true` on a read or on an unkeyed cancel. An `ME_*` reason is never a synchronous answer: the
matching engine's decision arrives later as an order event (section 5).

### 4.4 Public routes

#### GET /api/v2/markets

The core's configuration, as the gateway's core session holds it. No query parameters.

```json
{"configVersion":4,
 "markets":[{"marketId":"1","symbol":"BTC-USD","baseAsset":"BTC","quoteAsset":"USD","baseAssetId":"1","quoteAssetId":"2",
   "tickSize":"0.01","lotSize":"0.0001","minPrice":"0.01","maxPrice":"1000000","minQuantity":"0.0001",
   "maxQuantity":"1000","minNotional":"1","maxNotional":"10000000"}],
 "assets":[{"assetId":"1","code":"BTC","scale":8},{"assetId":"2","code":"USD","scale":8}]}
```

(Values are illustrative.) `baseAsset` and `quoteAsset` are `null` when the asset is not in the asset list. Errors: 503
`CORE_UNAVAILABLE` `the core config is not loaded yet`.

#### GET /api/v2/status

```json
{"ready":true,"configVersion":4,"behaviorVersion":5,"idempotencyWindowMs":60000,"moneyIdempotencyWindowMs":900000,
 "admission":[{"marketId":"0","gate":"OPEN","reasons":[],"circuitBreaker":false,"haltedBy":"NONE"},
              {"marketId":"1","gate":"OPEN","reasons":[],"circuitBreaker":false,"haltedBy":"NONE"}]}
```

- `ready`: the config is loaded, the core session is registered, the core speaks the schema version this build reads and
  the global gate is open.
- `admission[0]` with `marketId` `"0"` is the global gate; one row per market follows. `gate` is `OPEN`, `SUSPENDED` or
  `null` (not known yet). `reasons` lists the core's gate reasons (`ADMIN`, `RETENTION_BUDGET`, `BRIDGE_HALT`,
  `RECOVERY`, `ME_CAPACITY`, `GENESIS`, `APPLY_FAULT`, `ME_LEG_LIVE`, `ME_BEHAVIOR`), and on the global gate only
  `START_CHECK` (the exchange is checking itself after a restart), `CORE_BEHIND`, `MATCH_BEHIND` and `NO_MATCHING`
  (matching is not available) (1.2),
  `EXCHANGE_PAUSED` and `EXCHANGE_CLOSED` (1.2), and `CANCELS_ONLY`: open orders can be cancelled, new orders and amends
  are refused, and deposits and withdrawals work. `OTHER` is a reason this gateway does not know; a gate that lists it
  is `SUSPENDED`. New reasons can be added: treat one you do not know as closed for new orders. A new exchange shows `GENESIS` and
  `NO_MATCHING` until its matching is connected and an operator opens it.
- `haltedBy`: who halted the market: `NONE` exactly when `circuitBreaker` is `false`, else `OPERATOR` or `AUTOMATIC` (the
  exchange itself).
- Before a config is loaded: `{"ready":false,"configVersion":null,"behaviorVersion":null,"idempotencyWindowMs":null,"moneyIdempotencyWindowMs":null,"admission":[]}`.

Always 200 (except the 400s of 4.1).

### 4.5 Orders

#### Order lifecycle

Create is two-step. A 201 means the core accepted the order and took the hold; the order is `PENDING_NEW` (or
`PENDING_TRIGGER` for an armed stop). The matching engine's decision arrives later as an `order` frame on the user
stream (`event` `ACK_NEW`, `FILL`, or `REJECTED` with a `reason` of the `ME_*` family and `meReason`). A client without
the stream reads `GET /orders/{orderId}`.

| `status` | Meaning | Terminal |
|---|---|---|
| `PENDING_NEW` | accepted by the core with its hold; the matching engine has not acknowledged it yet | no |
| `PENDING_TRIGGER` | a stop or trailing stop waiting for its trigger | no |
| `NEW` | resting in the book | no |
| `PARTIALLY_FILLED` | resting, partly filled | no |
| `PENDING_CANCEL` | a cancel is accepted and on its way; it is confirmed once matching answers, so it can last while the gate shows `START_CHECK` or `NO_MATCHING` | no |
| `PENDING_REPLACE` | an amend is accepted and on its way | no |
| `FILLED` | fully filled | yes |
| `CANCELLED` | cancelled; `reason` is `null` for a cancel of its owner and `CANCELLED_BY_ADMIN` when the operator of the exchange cancelled it | yes |
| `REJECTED` | refused after acceptance (an `ME_*` reason from the matching engine, `meReason` says why) | yes |
| `EXPIRED` | expired (for example a GTD order past `expiresAt`) | yes |

The core keeps no terminal order: once an order is terminal, the open-orders read no longer lists it and
`GET /orders/{orderId}` answers from history (4.6).

Order event kinds on the stream (`event`): `ACCEPTED`, `DISPATCHED`, `ACK_NEW`, `FILL`, `CANCELLED`, `EXPIRED`,
`REJECTED`, `REPLACED`, `TRIGGERED`, `HOLD_CHANGED`, `SLICE_SUBMITTED`, `QUARANTINED`. Each event carries the full order
state.

#### The Order object

```json
{"orderId":"1042","clientOrderId":"7a1d3c52-0f4e-4b8e-9c1a-2b3c4d5e6f70","marketId":"1","side":"BUY","type":"LIMIT",
 "timeInForce":"GTC","price":"65000.5","stopPrice":null,"quantity":"0.01","filledQuantity":"0",
 "remainingQuantity":"0.01","status":"NEW","reason":null,"meReason":null,"meOrderId":"880017",
 "hold":{"assetId":"2","amount":"650.005"},"createdAt":1763373600123456,"updatedAt":1763373600131008,
 "displayQuantity":null,"expiresAt":null,"budget":null}
```

| Field | Notes |
|---|---|
| `clientOrderId` | the UUID the client sent, or `null` |
| `side` | `BUY`, `SELL` |
| `type` | `LIMIT`, `MARKET`, `LIMIT_MAKER`, `STOP_LOSS`, `STOP_LIMIT`, `TRAILING_STOP`, `ICEBERG` |
| `timeInForce` | `GTC`, `IOC`, `FOK`, `GTD` |
| `price` | `null` for `MARKET`, `STOP_LOSS`, `TRAILING_STOP` |
| `stopPrice` | `null` unless set |
| `reason` | the core reject reason name (4.3), `CANCELLED_BY_ADMIN` on an order the operator cancelled, or `null` |
| `meReason` | the matching engine's numeric reason code (table below), or `null` when not ME-sourced |
| `meOrderId` | the matching engine's id, or `null` before dispatch |
| `hold` | `{assetId, amount}`; rows built from an order event also carry `remaining` |
| `displayQuantity`, `expiresAt`, `budget` | present only on rows from the open-orders read (`GET /orders`, `GET /orders/{orderId}` of an open order, stream snapshot rows that no event changed); `null` when unset |

`meReason` codes. Expect more in later versions: show an unknown code as its number.

| `meReason` | Name | Meaning |
|---|---|---|
| 0 | `NONE` | no reason given |
| 1 | `PRICE_OUT_OF_RANGE` | the price is outside the market's price range |
| 2 | `PRICE_OFF_TICK` | the price is not a multiple of the tick |
| 3 | `LEVEL_FULL` | the price level holds no more orders |
| 4 | `BOOK_FULL` | the book holds no more orders |
| 5 | `OVERFLOW` | price times quantity is too large |
| 6 | `INVALID_QUANTITY` | the quantity is not valid |
| 7 | `MATCH_LIMIT` | the order traded against as many orders as one order may; the rest was cancelled |
| 8 | `WOULD_CROSS` | a `LIMIT_MAKER` order would trade at once |
| 9 | `NO_LIQUIDITY` | nothing on the other side to trade against |
| 10 | `ORDER_NOT_FOUND` | the order is not in the book |
| 12 | `IOC_REMAINDER` | the part of an `IOC` order that could not trade at once |
| 13 | `FOK_UNFILLABLE` | a `FOK` order could not be filled whole |
| 14 | `BUDGET_EXHAUSTED` | the money held for the order is used up |
| 15 | `AMEND_NO_REMAINDER` | fills on the way reached the amended quantity, so nothing was left to place |
| 16 | `AMEND_REMAINING_MISMATCH` | the amend did not fit the order as it stood in the book; the order is unchanged |
| 17 | `ZERO_QUOTE` | the trade would be worth less than the smallest money unit |
| 18 | `PROTECTION_PRICE` | the next price is beyond the order's price protection |
| 19 | `TOO_LATE` | the order was not executed in time and nothing was filled |

`TOO_LATE`: a `MARKET`, `IOC` or `FOK` order trades at once or not at all. One that reaches matching more than 10 s after
the exchange accepted it (matching was not available in between) is not executed at a price nobody saw: it ends
`REJECTED` with `reason` `ME_REJECTED` and `meReason` 19, `filledQuantity` `"0"`, and its hold is released. Place a new
order if you still want the trade. Orders that rest in the book and triggered stops have no such limit.

Rows from history (4.6) have the same fields as event rows: `hold.remaining` when the projection has it, and no
`displayQuantity`, `expiresAt` or `budget`.

#### POST /api/v2/orders

Headers: credential, `Idempotency-Key` (required), `Content-Type: application/json`.

| Field | Type | Rule |
|---|---|---|
| `marketId` | id string | required, 1 to 2147483647 (the core decides whether it exists) |
| `side` | `BUY`, `SELL` | required |
| `type` | order type | required |
| `timeInForce` | `GTC`, `IOC`, `FOK`, `GTD` | required; no default per type |
| `quantity` | money | required, above 0 |
| `price` | money | required and above 0 for `LIMIT`, `LIMIT_MAKER`, `STOP_LIMIT`, `ICEBERG`; refused for `MARKET`, `STOP_LOSS`, `TRAILING_STOP` |
| `budget` | money | only on `MARKET`, `STOP_LOSS`, `TRAILING_STOP` |
| `stopPrice` | money | required on `STOP_LOSS` and `STOP_LIMIT`, refused otherwise |
| `trailingDelta` | money | required on `TRAILING_STOP`, refused otherwise |
| `displayQuantity` | money | required on `ICEBERG` and below `quantity`, refused otherwise |
| `expiresAt` | integer, epoch µs | required with `GTD`, refused otherwise; from 1000000000000000 to 9007199254740991 |
| `clientOrderId` | UUID string | optional, not the nil UUID |

The gateway checks shape only. Tick, lot, band, balance, risk and market existence are the core's decisions.

```http
POST /api/v2/orders
X-API-Key: k_9f2c8a61b0e34d7a
Idempotency-Key: 5b0e8f2a-3c1d-4e6f-9a7b-1c2d3e4f5a6b
Content-Type: application/json

{"marketId":"1","side":"BUY","type":"LIMIT","timeInForce":"GTC","price":"65000.5","quantity":"0.01"}
```

201 (first decision) or 200 (`duplicate: true`):

```json
{"orderId":"1042","status":"PENDING_NEW","duplicate":false,"marketId":"1",
 "hold":{"assetId":"2","amount":"650.005"},"acceptedAt":1763373600123456,"eventSeq":88211}
```

`eventSeq` is the core's order event sequence number of this acceptance (the same space as the stream's `eventSeq`).

Errors: 4.1, 4.2, 4.3, and 400 `VALIDATION` `invalid order` with detail, one of: `quantity must be positive`,
`price is not part of a <TYPE> order`, `price is required and positive for a <TYPE> order`, `budget is only part of a
MARKET, STOP_LOSS or TRAILING_STOP order`, `stopPrice is required and positive for a stop order`, `stopPrice is only
part of a STOP_LOSS or STOP_LIMIT order`, `trailingDelta is required and positive for a TRAILING_STOP order`,
`trailingDelta is only part of a TRAILING_STOP order`, `displayQuantity is required and positive for an ICEBERG order`,
`displayQuantity is only part of an ICEBERG order`, `displayQuantity must be below quantity`, `expiresAt is required
with GTD`, `expiresAt is only part of a GTD order`, `expiresAt must be epoch microseconds between 1000000000000000 and
9007199254740991`; `invalid field` for `side` (`must be BUY or SELL`), `type`, `timeInForce`, `clientOrderId` (`must
be a UUID other than the nil UUID`), `expiresAt` (`must be an integer of epoch microseconds between 1000000000000000
and 9007199254740991`: not an integer, above an int64, or 0); 400 `MISSING_IDEMPOTENCY_KEY`; 400 `VALIDATION`
`invalid Idempotency-Key`.

#### GET /api/v2/orders?marketId=

The caller's open orders, read from the core (every page of the core's snapshot joined), in orderId order. `marketId`
is optional and filters the result; an unknown market gives an empty list.

```json
{"asOf":{"logPosition":51234816},"orders":[{"orderId":"1042", "...": "Order"}]}
```

`asOf.logPosition` is the core log position the read reflects. Read cache: an identical read by the same user within
`GATEWAY_QUERY_MIN_INTERVAL_MS` (250) is answered from the previous answer (same `asOf`) and costs no rate token. The
cache is dropped when this gateway instance completes a command for that user, so a fill, or a write through another
gateway instance, can be up to that interval late here. The user stream is the fast path for fills.

Errors: 4.1, 4.2, 400 `invalid field` for `marketId`.

#### GET /api/v2/orders/{orderId}

`orderId` is a positive decimal integer (else 400 `invalid orderId`). An open order of the caller answers from the core
(200 `Order`, with `displayQuantity`, `expiresAt`, `budget`). Any other id is looked up in history:

- the caller's row in history: 200 `Order` (history shape) with `asOf` (`{ageMs, stale, eventSeq, completeFrom}`, as on the pages of 4.6); an open order from the core has no `asOf`;
- no row, and the id is above the highest order id the projection has applied: 503 `HISTORY_UNAVAILABLE` with
  `Retry-After` `GATEWAY_HISTORY_LAG_RETRY_AFTER_MS` (1000): the order may exist and not be projected yet;
- otherwise 404 `NOT_FOUND` `not found`. An unknown order, another user's order and an order removed by history
  retention (4.6) give the same answer.

Errors: 4.1, 4.2, and the history errors of 4.6.

#### PUT /api/v2/orders/{orderId}

Amend. Body `{price?, quantity?}`: at least one, each above 0. `quantity` is the new total quantity. `Idempotency-Key`
required.

```json
{"price":"64990"}
```

200:

```json
{"orderId":"1042","status":"PENDING_REPLACE","duplicate":false}
```

Errors: 4.1 to 4.3, 400 `invalid field` (`field 'price' must be positive`, `field 'quantity' must be positive (the new
total quantity)`, `field 'price' or quantity is required`), `MISSING_IDEMPOTENCY_KEY`. Typical core answers: 404
`UNKNOWN_ORDER`, 409 `NOT_OPEN`, `AMEND_PENDING`, 422 as table 4.3.

#### DELETE /api/v2/orders/{orderId}

Cancel. No body (a body is 400 `this request takes no body`). `Idempotency-Key` optional.

200:

```json
{"orderId":"1042","status":"PENDING_CANCEL","duplicate":false}
```

- With a key, a retry gets the stored answer (`duplicate: true`). A cancel of an order already pending cancel is acked
  with `duplicate: true`.
- Without a key: if the gateway had to offer the cancel more than once (core session loss or leader change in flight)
  and the core then answers `UNKNOWN_ORDER` or `NOT_OPEN`, the answer is 200
  `{"orderId":"1042","status":"NOT_OPEN","duplicate":true,"reoffered":true}`: the order is not open, and whether this
  request closed it is not known. An acknowledged cancel that was re-offered also carries `"reoffered":true`. If the core
  answers the last offer with a 503 of table 4.3 (the exchange was paused or closed in between), the answer is 504
  `OUTCOME_UNKNOWN`: an earlier offer may have been applied.
- A single-offer cancel of an order that is no longer open answers 404 (`UNKNOWN_ORDER`; the core keeps no terminal
  order) or 409 (`NOT_OPEN`). An order that is not yours is answered as an
  unknown one in every case.

Send an `Idempotency-Key` when you need the exact answer. A keyed cancel is one of the requests the core remembers (section 3).

#### POST /api/v2/orders/cancel

Bulk cancel, as a loop of unkeyed cancels in parallel. Body, exactly one of:

- `{"orderIds":["1042","1043"]}`: a non-empty array of distinct order id strings;
- `{"all":true}` or `{"all":true,"marketId":"1"}`: the caller's open orders (of that market), in orderId order.

At most `GATEWAY_BULK_CANCEL_MAX` (200) orders are cancelled per request; the rest is reported, never looped over.

200:

```json
{"results":[{"orderId":"1042","state":"CANCEL_PENDING"},
            {"orderId":"1043","state":"NOT_OPEN","reoffered":true},
            {"orderId":"1044","state":"NOT_FOUND"}],
 "requested":3,"accepted":1,"truncated":false,"remaining":0}
```

| `state` | Meaning | Extra fields |
|---|---|---|
| `CANCEL_PENDING` | the core accepted the cancel | |
| `NOT_OPEN` | the order is not open (also an `UNKNOWN_ORDER` after a re-offer) | |
| `NOT_FOUND` | unknown or not yours | |
| `FAILED` | another core reject | `"code":"REJECTED","reason":"<core reason>"`; `code` is `EXCHANGE_PAUSED`, `EXCHANGE_CLOSED` or `ADMISSION_CLOSED` when the exchange takes no cancel (4.3) |
| `OUTCOME_UNKNOWN` | offered, unanswered by the deadline; or offered more than once and the last offer met a paused or closed exchange | `"code":"OUTCOME_UNKNOWN"` |
| `NOT_SENT` | never offered | `"code":"INTERNAL"`, `"CORE_UNAVAILABLE"` or `"OVERLOADED"` |

Any item answered after a re-offer carries `"reoffered":true`. `accepted` counts `CANCEL_PENDING`. `truncated` and
`remaining` say how many ids were not sent. `{"all":true}` with nothing open answers
`{"results":[],"requested":0,"accepted":0,"truncated":false,"remaining":0}`.

Rate cost: `orderIds` takes one principal token per id sent plus one; `all` takes one for the read, then one per order
up to `GATEWAY_PRINCIPAL_BURST - 1`. A request never costs more than one full bucket. A 429 here means nothing was sent;
wait for `Retry-After` and resend.

Errors: 4.1, 4.2 (for the open-orders read of `all`), 400 `invalid field` (`field 'orderIds' or all:true is required,
not both`, `must be a non-empty array of order ids`, `must hold decimal strings`, `lists order N twice`,
`field 'marketId' goes with all:true only`, `field 'all' must be true`).

### 4.6 History

`GET /api/v2/orders/history`, `GET /api/v2/fills` , `GET /api/v2/orders/{orderId}/trail` and the not-open case of `GET /api/v2/orders/{orderId}` read the
history projection, a PostgreSQL read model written by a separate projector. They are served when `GATEWAY_PG_URL` is
set and the projection's relations exist; otherwise they answer 503 `HISTORY_UNAVAILABLE`. Placing, amending and cancelling an order never
read it; of the balance routes only `GET /api/v2/balances/movements` does, on a database of its own (4.7).

| Route | Query parameters | Items, newest first |
|---|---|---|
| `GET /orders/history` | `limit`, `cursor`, `marketId`, `status` | `Order` (history shape), by `(updatedAt, orderId)` |
| `GET /fills` | `limit`, `cursor`, `marketId`, `orderId` | `Fill`, by `(executedAt, tradeId, orderId)` |

```http
GET /api/v2/fills?limit=2&marketId=1
Authorization: Bearer eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxMDA3IiwiZXhwIjoxNzYzMzgwMDAwfQ.sig
```

```json
{"items":[{"tradeId":"500231","orderId":"1042","marketId":"1","side":"BUY","price":"65000.5","quantity":"0.004",
           "maker":true,"executedAt":1763373601200311},
          {"tradeId":"500230","orderId":"1042","marketId":"1","side":"BUY","price":"65000.5","quantity":"0.006",
           "maker":true,"executedAt":1763373601195870}],
 "nextCursor":"ZjF8...","asOf":{"ageMs":120,"stale":false,"eventSeq":88230,"completeFrom":null}}
```

- `limit`: default `GATEWAY_HISTORY_LIMIT_DEFAULT` (100); above `GATEWAY_HISTORY_LIMIT_MAX` (1000) is 400, never
  clamped.
- `status`: one of the ten order statuses (else 400).
- Paging is keyset only: send `nextCursor` back unchanged with the same filters. `nextCursor: null` is the last page.
  A cursor of the other route, of other filters, or one that does not decode is 400 `invalid cursor`. There is no
  offset and no total. A row whose key does not change is served exactly once in a walk; an order updated during a walk
  moves to the top, so that walk does not serve it again, and a walk started over from the top does.
- `asOf.ageMs`: history is complete as of this long ago (database clock). `asOf.stale`: `ageMs` above `GATEWAY_HISTORY_STALE_MS` (5000). `asOf.eventSeq`: every event up to it is in the answer. `asOf.completeFrom`: `null` when the history is complete from the first order; else epoch microseconds, and nothing that happened before it is in any answer.
- Each history read takes one principal token.
- Each read has one deadline, `GATEWAY_PG_STATEMENT_TIMEOUT_MS` (2000), counted from when it is queued.
- Retention: history is kept forever unless the operator configures a retention window. With one, history older than
  the window is removed: an order whose status is terminal (`FILLED`, `CANCELLED`, `REJECTED`, `EXPIRED`) and whose
  `updatedAt` is older than the window goes whole, with its fills and its trail. An open order is never removed,
  however old. The pages then hold fewer rows, and a removed order answers 404 like an unknown one (its trail too).

| Status | code | error | Retry-After |
|---|---|---|---|
| 400 | `VALIDATION` | `invalid cursor` (detail `send the nextCursor of the previous page unchanged`, `the cursor belongs to another route`, `the cursor was issued for another filter: keep marketId, status and orderId as on the first page`), `malformed query string`, `invalid field` | |
| 503 | `HISTORY_BUSY` | `too many history reads at once` (queue `GATEWAY_PG_QUEUE` 64 full, or the read waited past its deadline) | `GATEWAY_HISTORY_BUSY_RETRY_AFTER_MS` (1000) |
| 503 | `HISTORY_UNAVAILABLE` | `history is not available` (no URL, no relations, no heartbeat, unreachable, timeout, another core genesis, older than `GATEWAY_HISTORY_MAX_AGE_MS` when set) | `GATEWAY_HISTORY_RETRY_AFTER_MS` (60000) |
| 503 | `HISTORY_UNAVAILABLE` | same text, for an order not projected yet | `GATEWAY_HISTORY_LAG_RETRY_AFTER_MS` (1000) |

#### GET /api/v2/orders/{orderId}/trail

Every record the core journalled for one of the caller's orders, oldest first, ordered by `eventSeq` only (a log
position is not unique: the fills of one trade batch share one). Query: `limit`, `cursor` (keyset, as above; a cursor
of another order or route is 400). Answer `{orderId, items, nextCursor, asOf}`; each item:

| Field | Meaning |
|---|---|
| `eventSeq` | the core's event sequence (integer) |
| `event`, `status` | the record's kind (`ACCEPTED`, `DISPATCHED`, `ACK_NEW`, `FILL`, `CANCELLED`, ...) and the order's status after it |
| `coreLogPosition` | core log position of the entry that applied it (integer) |
| `me` | `{epoch, egressSeq, journalSeq, at}` of the matching-engine record that caused it, or null: `epoch` (a string) the matching engine's genesis, `egressSeq` its egress sequence of that record, `journalSeq` its journal sequence, `at` its time in matching-engine cluster time (µs); the three are integers |
| `liquidity` | `TAKER`, `MAKER` or null |
| `tradeId`, `lastPrice`, `lastQty` | the trade, or null when the record has none |
| `holdRemaining`, `at` | the hold left after the record; core cluster time (µs) |

Stages: core accepted with its hold = `ACCEPTED`; forwarded to the matching engine = the `coreLogPosition` of
`ACCEPTED` for a new order (the core forwards it in the same entry; a stop order is forwarded when it triggers),
`DISPATCHED` for an amend or a cancel the core sends on its own; booked = `ACK_NEW` (`me`); matched = `FILL` (`me`);
settled by the core = that `FILL`'s `coreLogPosition`. "Accepted by the gateway" has no log position: keep your own
time for it.

Refusals: an unknown order and another user's order are the same 404 `NOT_FOUND`; an id above the projection's
`applied_order_id` with no row is 503 `HISTORY_UNAVAILABLE` with `GATEWAY_HISTORY_LAG_RETRY_AFTER_MS` (1000); every
other 400 and 503 of this section applies; a method other than GET is 405.

### 4.7 Balances

#### GET /api/v2/balances

Every asset in the core config, zero balances included, read from the core. The optional decimal string `demoTransferMax` gives the per-transfer limit for this asset when demo deposits and withdrawals are available (section 7).

```json
{"asOf":{"logPosition":51234816},
 "assets":[{"assetId":"1","asset":"BTC","available":"0.5","locked":"0","total":"0.5"},
           {"assetId":"2","asset":"USD","available":"9349.995","locked":"650.005","total":"10000"}]}
```

Read cache as for `GET /orders`. Errors: 4.1, 4.2.

#### GET /api/v2/balances/movements

What the caller's balances did, newest first: one item per balance change the core journalled for the caller (a
deposit, a withdrawal, each side of a trade's settlement, the opening balance). Read from the core money database
through a read-only view, never from the core and never from the history projection. Display only: the balances of
`GET /api/v2/balances` are the authority.

Query: `assetId` (an asset id, `"0"` included; absent = every asset), `limit` (as 4.6), `cursor` (keyset, bound to
`assetId`; a cursor of another route or another `assetId` is 400). Answer `{items, nextCursor}`; there is no `asOf`.

```json
{"items":[{"journalSeq":4,"legNo":1,"logPosition":51234816,"kind":"settle","assetId":"0","asset":"USD",
           "delta":"-200","balanceAfter":"800","at":1763373601200311,"tradeId":"500231","marketId":"1"},
          {"journalSeq":2,"legNo":0,"logPosition":51200000,"kind":"deposit","assetId":"1","asset":"BTC",
           "delta":"5","balanceAfter":"5","at":1763373500000042,"tradeId":null,"marketId":null}],
 "nextCursor":"bTF8..."}
```

| Field | Meaning |
|---|---|
| `journalSeq`, `legNo` | the core money journal's sequence of the movement and the leg within it (integers); together unique, the paging key |
| `logPosition` | core log position of the entry that produced the movement (integer) |
| `kind` | `opening`, `deposit`, `withdrawal` or `settle` |
| `assetId`, `asset` | the asset (id as a string) and its code from the core config (null when the config does not name it) |
| `delta` | the signed change of the asset's total (available + locked), a decimal string (`"-200"`, `"5"`) |
| `balanceAfter` | the asset's total after the movement, a decimal string |
| `at` | core cluster time of the movement (µs), null for `opening` |
| `tradeId`, `marketId` | the trade and its market for `settle`, else null |

`delta` of a deposit or withdrawal is the journalled amount; for an opening leg it is `balanceAfter` minus the previous
`balanceAfter` of the same asset for the caller (0 before the first); for a settle leg it is `balanceAfter` minus the
previous `balanceAfter` of the same asset, and null when no earlier leg is kept (age retention may have deleted it). A trade between two orders of the
same user has two legs per asset, one per side.

Retention: when the operator enables age retention of the money history, the oldest movements are deleted, each
with all of its legs. The route has no floor marker and no error for it: a walk ends earlier, and a page that reaches
the deleted range holds only the kept rows, so a cursor that points into it answers 200 with `items: []` and
`nextCursor: null`, like the last page.

Errors: 400 `VALIDATION` (as 4.6); 503 `MOVEMENTS_UNAVAILABLE` when the gateway has no `GATEWAY_MONEY_PG_URL` (detail
`this gateway does not read the money database`) or that database cannot answer (Retry-After
`GATEWAY_HISTORY_RETRY_AFTER_MS`, 60000); 503 `HISTORY_BUSY` when the read queue is full. A read takes one token of
the caller's bucket.

## 5. User stream: `/ws/v2`

`oe-stream` serves the caller's own orders, fills and balances. It holds no state that survives a restart.

### 5.1 Connecting

Path `/ws/v2` only (other paths 404). Any query string is 400. A plain HTTP request is 426. Exactly one credential, by
one of:

1. `Sec-WebSocket-Protocol: bearer, <token>` (browsers). The server answers with the `bearer` subprotocol. Any other
   subprotocol value is 401.
2. `Authorization: Bearer <token>` or `X-API-Key: <key>` (non-browser clients).
3. No credential header: the upgrade is accepted and the first client frame must be
   `{"op":"auth","token":"<token>"}` within `STREAM_WS_AUTH_TIMEOUT_MS` (5000). No frame confirms success; a failure
   closes the connection.
4. No credential at all, for the engine status only: no credential header and the first frame exactly
   `{"op":"subscribe","channels":["engine"]}` (no `resume`). See 5.8.

The subprotocol and the first frame carry a bearer token (demo, JWT or dev). An API key travels only in `X-API-Key`.
A header credential that fails is answered over HTTP before the upgrade: 401 `UNAUTHORIZED`, 429 `RATE_LIMITED`,
503 `AUTH_UNAVAILABLE` or `AUTH_BUSY`, with the error body of 1.1.

An uncached demo token takes one `STREAM_TOKEN_LOOKUP_RATE` (60/min) and `STREAM_TOKEN_LOOKUP_BURST` (20) token for
its source before the users store is asked. The source is the socket peer unless it is in `STREAM_TRUSTED_PROXIES`;
then it is the right-most untrusted address in `STREAM_CLIENT_IP_HEADER` (`X-Forwarded-For`). Header, subprotocol and
first-frame credentials share this budget, and IPv6 sources share it by `STREAM_SOURCE_IPV6_PREFIX` bits.

```http
GET /ws/v2 HTTP/1.1
Upgrade: websocket
Connection: Upgrade
Sec-WebSocket-Version: 13
Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==
Sec-WebSocket-Protocol: bearer, q3W0mB8x...
```

At most `STREAM_MAX_CONNECTIONS` (2000) connections per instance; above that the socket is closed at accept. Before its
request head a socket has no known client, so only instance-wide bounds apply there: at most
`STREAM_MAX_PENDING_HEADERS` (256) sockets of all sources together may be waiting for their head, each for at most
`STREAM_WS_AUTH_TIMEOUT_MS`; above it the socket is closed at accept. From the head on, the client source (the source
of the token lookup budget above) may hold at most `STREAM_SOURCE_MAX_CONNECTIONS` (64) connections, including at most
`STREAM_SOURCE_MAX_PENDING` (8) that have not authenticated or opened anonymously; above either the upgrade is answered
HTTP 429 `RATE_LIMITED`. IPv6 addresses share these quotas by `STREAM_SOURCE_IPV6_PREFIX` (64) bits, and IPv4-mapped
addresses share the IPv4 source's quota. One authenticated user may hold at most `STREAM_USER_MAX_CONNECTIONS` (8)
sockets. The pending-head, source and user caps must remain below the global cap, retaining capacity for other users'
new and reconnecting clients. A user refusal is HTTP 429 before upgrade or close 1013 `USER_CAPACITY` after first-frame
authentication. Of the global
connections, at most `STREAM_ANON_MAX_CONNECTIONS` (500) may be anonymous (5.8).

### 5.2 Client frames

Text frames of one JSON object, at most `STREAM_WS_MAX_MESSAGE_BYTES` (65536).

| Frame | Notes |
|---|---|
| `{"op":"subscribe","channels":["orders","fills","balances"],"resume":{"eventSeq":88211}}` | `channels` a non-empty list of `orders`, `fills`, `balances`, `engine`; `resume` optional (5.5) |
| `{"op":"unsubscribe","channels":["balances"]}` | |
| `{"op":"ping"}` | answered with `pong` |

Each op takes exactly the keys shown (`resume` only on `subscribe`, and exactly `{"eventSeq":N}` inside it). A bad
frame is answered with an `error` frame and the connection stays open: not a JSON object, no `op`, unknown `op`,
unknown key, a key named twice (`field op is given twice`), unknown channel, a bad `resume`, a second `auth`. A full internal command ring answers `error` with code
`OVERLOADED` ("the stream is overloaded; send the op again").

An authenticated connection may send 10 ops a second with a burst of 50, `ping` included; above that the op is not
taken and is answered `error` with code `RATE_LIMITED` (the connection stays open). These rates are fixed, not
settings; a client needs one `subscribe` per connection and a `ping` every 30 seconds or so.

### 5.3 Server frames

Every server frame has `type`. Ids and money follow section 1; `eventSeq` is a JSON integer.

| `type` | Body | When |
|---|---|---|
| `subscribed` | `{"type":"subscribed","channels":["orders","fills"]}` | after every subscribe and unsubscribe; lists the channels now active |
| `snapshot` (orders) | `{"type":"snapshot","channel":"orders","asOf":{"eventSeq":88200},"orders":[Order,...]}` | on subscribe to `orders` and after a `resync` |
| `snapshot` (balances) | `{"type":"snapshot","channel":"balances","assets":[{"assetId":"2","asset":"USD","available":"9349.995","locked":"650.005"}]}` | on subscribe to `balances`, and again after the stream re-registers with the core or loses order events (5.5) |
| `order` | `{"type":"order","eventSeq":88212,"event":"FILL","order":Order}` | every order event of the user; `event` is the core event kind |
| `fill` | `{"type":"fill","eventSeq":88212,"fill":{"tradeId":"500231","orderId":"1042","marketId":"1","side":"BUY","price":"65000.5","quantity":"0.004","maker":null,"executedAt":1763373601200311}}` | one per `FILL` event with a trade (`tradeId` above 0; a `FILL` without one goes out as an `order` frame only); never coalesced; `maker` is `null` on the stream (it is set in history) |
| `balance` | `{"type":"balance","assetId":"2","asset":"USD","available":"9349.995","locked":"650.005"}` | each change of one of the user's balances |
| `admission` | `{"type":"admission","marketId":"0","gate":"SUSPENDED","reasons":["ADMIN"],"circuitBreaker":false,"haltedBy":"NONE"}` | to every signed-in connection, subscribed or not; `reasons` and `haltedBy` as in `GET /status` (4.4) |
| `heartbeat` | `{"type":"heartbeat","eventSeq":88230}` | every `STREAM_HEARTBEAT_MS` (5000) to connections with `orders` or `fills` active |
| `pong` | `{"type":"pong","eventSeq":88230}` | answer to `ping`; `eventSeq` is `null` while no event channel is live or a resume is pending |
| `resync` | `{"type":"resync","reason":"EVENT_GAP"}` | the stream cannot continue the sequence (5.5) |
| `error` | `{"type":"error","code":"VALIDATION","error":"unknown channel (orders, fills, balances, engine)"}` | a refused client frame; codes `VALIDATION`, `OVERLOADED`, `FEATURE_DISABLED`, `RATE_LIMITED` |
| `engine` | `{"type":"engine","core":{...},"matchingEngine":{...},"bridge":{...},"stream":{...}}` | on connect and on change, at most once per `STREAM_ENGINE_FRAME_MIN_MS` (1000); display telemetry, not user data. A signed-in connection gets it whatever its channels; an anonymous one while it holds `engine` |
| `election` | `{"type":"election","cluster":"core","phase":"start",...}` | a leader election seen by the engine poller (`phase` `start` or `end`) |

Order rows in an `order` frame carry `hold.remaining` and no `displayQuantity`, `expiresAt` or `budget`. Rows in an
orders snapshot have the open-orders shape unless an event changed them during the snapshot read.

When the `balances` channel is off on the instance (`STREAM_BALANCE_STREAM=off`), a subscribe that names it gets
`{"type":"error","code":"FEATURE_DISABLED","error":"the balances channel is off on this stream (STREAM_BALANCE_STREAM)"}`
and the other channels are subscribed.

Order of frames after `subscribe` to `orders` and `fills`: `subscribed`, the orders `snapshot`, the `fill` frames of
events folded into the snapshot, then live `order` and `fill` frames above `asOf.eventSeq`. Subscribing to `fills`
alone sends no snapshot; fills flow from the next event.

`engine` frame fields: `core` and `matchingEngine` each hold `{configured, term, leaderId, nodes:[{id, machine, role, live,
recovery, term, commitPosition, appliedPosition, behindBytes, entriesBehind, snapshot:{position, atUs, stateHash,
agreement, kind}, version, buildCommit, error}], lastElection, snapshot:{position, atUs, agreement, comparedPosition,
divergedNodes, divergedReplicas}, maintenance}`
(`lastElection` is null or `{atUs, previousLeaderId, leaderId, previousTerm, term, durationMs, observedGapMs}`);
`bridge` is `{consumedJournalSeq, meJournalSeq, entriesBehind}`; `stream` is `{version, buildCommit}`, the build of
the oe-stream instance that sent the frame (the values its `--version` prints). Fields with no source are `null`.

A node's `machine` is `null` or `{type, vcpu, memoryMiB, zone}`, the machine the node runs on, so that a reader can judge
the engines' timings against the hardware: `{"type":"e2-standard-2","vcpu":2,"memoryMiB":8192,"zone":"europe-west1-b"}`.
`type` and `zone` are strings, `vcpu` and `memoryMiB` JSON integers; an unknown part is `null`. It is what the operator
configured, not a measurement, so an `unreachable` node has it too. Two optional settings give it, both unset by default:

| Setting | Value |
|---|---|
| `STREAM_CORE_NODE_MACHINES` | `<memberId>@<type>;<vcpu>;<memoryMiB>;<zone>[,...]` for nodes of `STREAM_CORE_NODE_ENDPOINTS` |
| `STREAM_ME_NODE_MACHINES` | the same for nodes of `STREAM_ME_NODE_ENDPOINTS` |

**Setting either one makes these values public**: the `engine` frame goes to anonymous connections, so anyone who can open
the stream can read them. A node's address and host name are never part of the frame.

`lastElection` is the election that made the present leader leader. `atUs`, `term` and `leaderId` come from that leader,
so they are there for a cluster in its first term and after a restart of oe-stream; `previousLeaderId`, `previousTerm`
and `observedGapMs` are `null` unless this oe-stream saw the change.

`maintenance` is always there: `null`, or `{"nodeId":1,"sinceUs":1798024608962017}` while the operator says that this
cluster is being updated (section 8). `nodeId` is the node being worked on, `null` when none is away for the update at the
moment; `sinceUs` is when the notice began. It is what the operator said, never a guess from a node that is away, and it
changes no other field: roles, positions, elections and errors are reported as without it. It returns to `null` when the
operator withdraws it or stops renewing it.

`snapshot.agreement` is `matched` or `diverged` for the state at `snapshot.comparedPosition`, and `null` when fewer than
two hashes could be compared. A core in shadow mode writes stub snapshots (`kind` `stub`, no `stateHash`); there the images
two producers wrote at one position are compared, and `comparedPosition` can be older than `position`. `divergedNodes` and
`divergedReplicas` name the producers whose hash differs from the majority, or every one when there is no majority.

A node's `error` is `null` or one code of a fixed set; the frame never carries the text behind it (that names hosts and
addresses and stays in the oe-stream process log, one line each time a node's reason changes):

| `error` | Meaning |
|---|---|
| `timeout` | no answer within `STREAM_ENGINE_POLL_TIMEOUT_MS` (a name lookup still running included) |
| `refused` | the node's address refused the connection (no process listening) |
| `unreachable` | the name did not resolve, there is no route, or the connection broke |
| `bad_answer` | an answer that is not a node probe: over `STREAM_ENGINE_MAX_BODY_BYTES` or unreadable, `/metrics` not 200, `/health` without a role or with an unknown one, no member id |
| `wrong_member` | the endpoint reports another member id than the one configured for it |

`role` is `unreachable` when neither `/health` nor `/metrics` answered; when only one answered, `role` is `null` and
`error` is the code of the request that failed. `election` start
frames carry `atUs, previousTerm, previousLeaderId, lastCommitPosition, candidates`; end frames carry `atUs,
previousTerm, previousLeaderId, term, leaderId, firstEntryPosition, durationMs, observedGapMs, orderEntryReopened`.

### 5.4 Heartbeat and liveness

- `eventSeq` is the exchange-wide, dense order event sequence. The stream's watermark is the highest `eventSeq` up to
  which it has received every event. `heartbeat` and `pong` carry it, so a quiet user's position keeps moving.
- The server sends a WebSocket ping every `STREAM_WS_PING_MS` (15000) while it is not writing. A connection that sent
  nothing (no frame, no pong) for `STREAM_WS_IDLE_MS` (60000) is closed 1001. The ping interval is always below the idle bound.

### 5.5 Resume and resync

Name `orders` and `fills` in one `subscribe`: a position is one for both. Keep the last `eventSeq` of any frame you
received (`order`, `fill`, `heartbeat`, `pong`, `snapshot.asOf`). On reconnect, subscribe with
`"resume":{"eventSeq":N}`:

- the stream's window (`STREAM_EVENT_WINDOW`, 65536 events) holds event N and every event above it: the fill of event N
  if you have one there, then your events above N, are replayed as `order` and `fill` frames, with no snapshot;
- the window is younger than N but the core's event ring still covers N: the stream backfills its window once from the
  core, then replays;
- N is above the stream's watermark: the resume waits until the stream reaches N;
- otherwise (N too old, or ahead of anything the core has): `resync` with reason `RESUME_TOO_OLD`, then a fresh
  snapshot.

**After a resume a fill can come twice. Drop it by `tradeId` and `orderId` together.** A trade of yours is two frames
with one `eventSeq`, `order` and then `fill`, and a connection can end between them. You cannot tell from N whether the
second one arrived, so the stream sends the `fill` of event N again on every resume that takes `fills`, before anything
else. It is the same message, byte for byte. Use both ids: one trade can be between two orders of yours, and then it is
two fills with one `tradeId`. A client that adds up fills without looking at the ids counts such a fill twice. The
`order` frame of event N is not repeated: it is a state, and you have it. A fill from just before your first snapshot
can arrive this way too.

A long replay is handed over as fast as you read it and does not count as slow (5.6). `heartbeat` frames start again,
and `pong` names a position again, once the replay has reached the live events.

Resume once per connection. One user may resume 2 times a second over all its connections, with a burst of 32 (or four
times `STREAM_USER_MAX_CONNECTIONS` when that is more); above that the connection is closed with code 1013
`RATE_LIMITED`: reconnect after a delay and resume then. The rate is fixed, not a setting. Refusals are counted in
`stream_ws_ops_limited_total{reason="op"|"resume"}`.

`resync` reasons: `EVENT_GAP` (events were lost and could not be replayed), `LEADER_CHANGE` and `SESSION_LOST` (the
stream's core session changed and the replay could not cover the hole), `RESUME_TOO_OLD`. After a `resync` the stream
sends a new orders snapshot to connections subscribed to `orders`; a `fills`-only connection continues with the next
fill. Balances are not sequenced: the stream reads them again and sends a new `balances` snapshot when it registers with
the core again and whenever it sees that it lost order events from the core, also when they could be replayed and no
`resync` is sent. A `balances` snapshot replaces every amount shown. These reads share
`STREAM_QUERY_RATE` with all others, so the new snapshot can take a moment. Not covered: a balance change lost
with no order event lost beside it (a deposit or a withdrawal has none) is not noticed, and the amount shown is wrong
until the asset's next change or the next `balances` snapshot.

A `resync` can also follow a moment in which very many orders change at once, for example when they expire together.
The orders snapshot after it shows the orders that are still open, so ended orders are gone from it; the single `order`
events and any fills in between do not come over the stream. Read them with `GET /api/v2/orders/history` and
`GET /api/v2/fills`, as described below.

When you take `fills`, the trades that happened while the stream read the snapshot follow it as `fill` frames, and
`asOf.eventSeq` is the position before the first of them. The orders in the snapshot can be newer than that position,
never older.

**Closing the fills gap of a resync.** After a `resync` take E, the `eventSeq` of the first frame that follows it: the orders `snapshot` (`asOf.eventSeq`), or for a fills-only connection the first `heartbeat`. Read `GET /api/v2/fills` from the newest down to your last known fill, again until an answer's `asOf.eventSeq` is at least E, and drop duplicates by (tradeId, orderId). Where no history projection runs, `/fills` answers 503 `HISTORY_UNAVAILABLE` and the gap cannot be closed.

### 5.6 Slow consumers

Each connection may fall behind by `STREAM_WS_QUEUE_MESSAGES` (2048) frames and `STREAM_WS_QUEUE_BYTES` (2097152)
bytes, counting frames waiting in the stream and frames the writer holds unwritten. The byte test leaves out
the largest frame sent since the connection was last empty, so one snapshot larger than the byte bound still goes out.
All connections of one stream together may hold `STREAM_WS_QUEUE_TOTAL_BYTES` (67108864) bytes, counted with 160 bytes
more for each frame; above it the connection that holds the most is closed, then the next.
Queued `order` frames of one order coalesce to the latest state; `fill` frames never coalesce. At any of these bounds
the connection is closed with code 4001 (`RESYNC`): nothing is dropped silently. Reconnect and resume from your last
`eventSeq`. A client that stopped reading cannot receive the close frame; its socket is closed after
`STREAM_WS_IDLE_MS`. One slow client never delays another.

### 5.7 Close codes

| Code | Reason |
|---|---|
| 1001 | idle (`STREAM_WS_IDLE_MS`) |
| 1003 | a binary frame (text frames only) |
| 1008 | first-frame auth failed (`UNAUTHORIZED`), timed out (`AUTH_TIMEOUT`), the JWT of the connection expired (`AUTH_EXPIRED`), its demo token was logged out or rotated (`AUTH_REVOKED`), or the first frame was neither `{"op":"auth","token":"..."}` nor the anonymous `{"op":"subscribe","channels":["engine"]}` |
| 1009 | a client frame above `STREAM_WS_MAX_MESSAGE_BYTES` |
| 1013 | first-frame auth could not be checked, or the users store has not confirmed the connection's demo token for `GATEWAY_TOKEN_STALE_MS` (`AUTH_UNAVAILABLE`), the user is at `STREAM_USER_MAX_CONNECTIONS` (`USER_CAPACITY`), the stream could not open the connection (`OVERLOADED`), the user resumed too often (`RATE_LIMITED`, 5.5), or anonymous connections are at `STREAM_ANON_MAX_CONNECTIONS` (`ANON_CAPACITY`) |
| 4001 | `RESYNC`: an outbound bound was reached (5.6) |
| 4003 | a client frame named a user |

### 5.8 Anonymous engine status

A signed-out viewer can follow the engine status. With no credential header, a first frame of exactly
`{"op":"subscribe","channels":["engine"]}` (no `resume`) opens the connection with no user. It is answered
`{"type":"subscribed","channels":["engine"]}`, then the newest `engine` frame, then every later `engine` frame and every
`election` frame. Nothing else is sent to it: no `snapshot`, `order`, `fill`, `balance`, `admission` or `heartbeat`,
and the stream asks the core nothing for it.

On an anonymous connection `ping` and `unsubscribe` are taken (after unsubscribing `engine` no engine or election frame
follows until it is subscribed again); `pong` carries `"eventSeq":null`. A `subscribe` naming `orders`, `fills` or
`balances`, a `resume`, and an `auth` op are answered `error` with code `VALIDATION` and the connection stays open; to
sign in, open a new connection with a credential. `subscribe` and `unsubscribe` ops above 1 per second (burst 4) are
answered `error` with code `RATE_LIMITED`. A `userId` key closes 4003 and the idle rule is the same as for any connection.

At most `STREAM_ANON_MAX_CONNECTIONS` (500) anonymous connections per instance, a share of `STREAM_MAX_CONNECTIONS`
that must be below it; above it the first frame is answered with a close 1013 `ANON_CAPACITY`. An anonymous connection
has its own outbound bound, `STREAM_ANON_WS_QUEUE_MESSAGES` (8) and `STREAM_ANON_WS_QUEUE_BYTES` (65536), with the
4001 close of 5.6 at the bound (queued `engine` frames coalesce to the newest). Neither an anonymous open nor a refusal
counts as an auth failure; `/metrics` shows `stream_ws_anon_connections` and
`stream_ws_anon_refused_total{reason="capacity"|"op"}`.

## 6. Rate and size settings a client can hit

| Setting | Default | Effect |
|---|---|---|
| `GATEWAY_PRINCIPAL_RATE`, `GATEWAY_PRINCIPAL_BURST` | 50/s, 100 | per-user bucket for every core-backed and history route; 429 |
| `GATEWAY_QUERY_RATE`, `GATEWAY_QUERY_BURST` | 100/s, 200 | core reads per gateway instance; a read that waits past its deadline is 503 `OVERLOADED` |
| `GATEWAY_QUERY_MIN_INTERVAL_MS` | 250 | read cache of `GET /orders` and `GET /balances` |
| `GATEWAY_BULK_CANCEL_MAX` | 200 | ids cancelled per bulk request |
| `GATEWAY_REQUEST_TIMEOUT_MS` | 5000 | core deadline; 504 or 503 after it |
| `GATEWAY_MAX_INFLIGHT` | 4096 | requests held for the core per instance; 503 `OVERLOADED` |
| `GATEWAY_MAX_BODY_BYTES`, `GATEWAY_MAX_HEADER_BYTES` | 65536, 8192 | 413, 431 |
| `GATEWAY_MAX_CONNECTIONS` | 2000 | HTTP connections per instance; above, closed at accept |
| `GATEWAY_HTTP_IDLE_TIMEOUT_MS` | 60000 | idle keep-alive connection closed |
| `GATEWAY_HISTORY_LIMIT_DEFAULT`, `GATEWAY_HISTORY_LIMIT_MAX` | 100, 1000 | history page size |
| `GATEWAY_PG_QUEUE`, `GATEWAY_PG_STATEMENT_TIMEOUT_MS` | 64, 2000 | history queue and deadline (each pool's queue: history, money) |
| `GATEWAY_MONEY_PG_URL`, `GATEWAY_PG_MONEY_POOL` | unset, 2 | the core money database for `GET /balances/movements`, and its connections; unset: 503 `MOVEMENTS_UNAVAILABLE` |
| `GATEWAY_REGISTER_RATE`/`_BURST`, `GATEWAY_LOGIN_RATE`/`_BURST`, `GATEWAY_AUTH_SOURCE_RATE`/`_BURST` | 1/s 5, 10/s 20, 10/min 10 | register and login |
| `GATEWAY_TRUSTED_PROXIES`, `GATEWAY_CLIENT_IP_HEADER` | required (no default; `none` refused), `X-Forwarded-For` | the client source of every per-source budget |
| `GATEWAY_TOKEN_LOOKUP_RATE`/`_BURST` | 60/min, 20 | unknown bearer tokens per source |
| `GATEWAY_EDGE_READY_SOURCE_RATE`/`_BURST` | 10/s, 20 | `GET /ready/edge` per source |
| `GATEWAY_ENVIRONMENT_ID` | unset | the environment's id named in `GET /ready/edge` (a DNS label) |
| `GATEWAY_FAUCET_RATE`, `GATEWAY_FAUCET_BURST`, `GATEWAY_FAUCET_MAX_AMOUNT` | 1/s, one period's count, per asset | treasury lane |
| core limits: `idempotencyWindowMs`, `moneyIdempotencyWindowMs`, and the bounds of remembered requests, users and open orders | 60000 ms, 900000 ms, the operator's | replicated core settings (section 3) |
| `STREAM_WS_QUEUE_MESSAGES`, `STREAM_WS_QUEUE_BYTES` | 2048, 2097152 | how far one connection may fall behind; 4001 close |
| `STREAM_WS_QUEUE_TOTAL_BYTES` | 67108864 | what all connections of one stream may hold together; the largest is closed 4001 |
| `STREAM_WS_MAX_MESSAGE_BYTES` | 65536 | 1009 close |
| `STREAM_WS_AUTH_TIMEOUT_MS`, `STREAM_WS_PING_MS`, `STREAM_WS_IDLE_MS` | 5000, 15000, 60000 | stream liveness |
| `STREAM_HEARTBEAT_MS` | 5000 | heartbeat frame |
| `STREAM_EVENT_WINDOW` | 65536 | events a resume can be served from without the core |
| `STREAM_USER_LINGER_MS` | 30000 | a reconnect inside it is served from the stream's cache |
| `STREAM_QUERY_RATE`, `STREAM_QUERY_BURST` | 50/s, 10 | core reads per stream instance (snapshots, balances) |
| `STREAM_MAX_CONNECTIONS` | 2000 | WebSocket connections per instance |
| `STREAM_TOKEN_LOOKUP_RATE`, `STREAM_TOKEN_LOOKUP_BURST` | 60/min, 20 | uncached demo bearer tokens per source before a users-store lookup |
| `STREAM_TRUSTED_PROXIES`, `STREAM_CLIENT_IP_HEADER` | required (no default; `none` refused), `X-Forwarded-For` | the client source of connection quotas and token lookup budgets |
| `STREAM_MAX_PENDING_HEADERS` | 256 | sockets of all sources that have not delivered their request head; above, closed at accept |
| `STREAM_SOURCE_MAX_CONNECTIONS`, `STREAM_SOURCE_MAX_PENDING` | 64, 8 | connections and pre-auth connections per client source, from the request head on; 429; each cap retains global capacity for other sources |
| `STREAM_SOURCE_IPV6_PREFIX` | 64 | IPv6 source quota prefix; IPv4-mapped addresses use their IPv4 source |
| `STREAM_USER_MAX_CONNECTIONS` | 8 | authenticated connections per user; 429 before upgrade or close 1013 after first-frame auth |
| `STREAM_ANON_MAX_CONNECTIONS` | 500 | anonymous (engine status only) connections, inside `STREAM_MAX_CONNECTIONS` and below it; above, the first frame is closed 1013 |
| `STREAM_ANON_WS_QUEUE_MESSAGES`, `STREAM_ANON_WS_QUEUE_BYTES` | 8, 65536 | an anonymous connection's outbound bound; 4001 close |

Rates are written `<n>/s` or `<n>/min`.

## 7. Treasury lane (demo faucet)

Deposit and withdraw exist for demos that hand out play money. The lane is **off by default**. Enabling it requires an explicit mode,
`GATEWAY_TREASURY_CREDENTIAL` and `GATEWAY_FAUCET_MAX_AMOUNT`. A missing credential or limit prevents startup. `/health` shows `"treasuryLane":"on"` or `"off"`.

A treasury credential can credit and debit any user for any amount. The caps below live in the gateway process, so
they guard against bugs, not against whoever controls that process. Production deployments keep the lane off.

With the lane off both routes answer 404 FEATURE_DISABLED and registration funds nothing.

The manual-demo-balances capability supports GATEWAY_ALLOW_TREASURY_LANE values manual-devbox and manual-test.
Only a signed-in demo user with a bearer token can deposit or withdraw in these modes. API keys have no transfer permission.
These modes require GATEWAY_ENVIRONMENT_ID, the treasury credential and at least one cap. Registration always
starts at zero. Manual caps use `assetId:CODE:amount`, e.g. `0:BTC:0.01,4:USD:100`. Use canonical decimals without redundant zeros, up to eight fractional digits. Both the number and the code must
match the current asset. The authenticated balances response includes a decimal string demoTransferMax only for
assets that support transfers. Clients should hide transfers if it is absent. The operator must restrict manual
modes to development and test deployments. Older builds reject these modes at startup.

The `funded-demo-balances` capability adds `funded-devbox` and `funded-test` for isolated simulated ledgers.
Both require an environment ID and the treasury credential. Set `GATEWAY_FAUCET_MAX_AMOUNT` to comma-separated
`assetId:CODE:manual:registration:simulator` rows. A zero denies that use. Each row must enable at least one use.
Asset IDs and codes must be unique and must match the active catalog.

- Manual amounts limit each deposit or withdrawal by a demo account.
- Registration amounts apply only after a successful new account insert. A catalog mismatch among the
  registration assets stops the whole plan before any deposit. A login never grants funds.
- Simulator limits apply only to deposits authenticated with the simulator's API keys for users 900001–900070
  (ten bots for each of the seven simulator markets) and 900999. A bot cannot withdraw or fund a different user.

For example, `2:USD:0:10000:0` grants 10,000 simulated USD to a new user if USD has ID 2.
It leaves manual transfers and bot funding disabled for USD. Never use demo modes on production or preproduction ledgers.

#### POST /api/v2/balances/deposit, POST /api/v2/balances/withdraw

Always for the caller's own userId. `Idempotency-Key` required.

```http
POST /api/v2/balances/deposit
Authorization: Bearer q3W0mB8x...
Idempotency-Key: faucet-2026-11-17-001
Content-Type: application/json

{"assetId":"2","amount":"1000"}
```

200:

```json
{"assetId":"2","amount":"1000","available":"10349.995","duplicate":false}
```

`available` is the new available balance of that asset.

| Status | code | error | detail |
|---|---|---|---|
| 400 | `VALIDATION` | `invalid field` | `field 'assetId' ...` (0 to 2147483647), `field 'amount' must be above zero` |
| 400 | `VALIDATION` | `unknown asset` | `assetId N is not in the core's asset list (/api/v2/markets)` |
| 400 | `MISSING_IDEMPOTENCY_KEY` | | |
| 404 | `FEATURE_DISABLED` | `Demo deposits and withdrawals are disabled.` or `Demo transfers are unavailable for this asset.` | |
| 409 | `CONFLICT` | `conflict` | reason `REQUEST_ID_MISMATCH` |
| 422 | `REJECTED` | `above the faucet cap` | `at most <cap> of asset N per request`, or `asset N has no GATEWAY_FAUCET_MAX_AMOUNT entry` |
| 503 | `START_CHECK` | the text of 4.3 | both: not a final answer. Nothing was booked: send the same request again with the same `Idempotency-Key` after `retryAfterMs`; it is booked once |
| 503 | `CORE_BEHIND` | the text of 4.3 | both: nothing was booked, and sending again does not help until an operator has acted |
| 503 | `EXCHANGE_PAUSED`, `EXCHANGE_CLOSED` | the texts of 4.3 | both: nothing was recorded; after a pause the same key may be sent again |
| 422 | `REJECTED` | `rejected by the core` | reason `INSUFFICIENT_FUNDS` (withdraw), `INVALID_AMOUNT`, `BALANCE_OVERFLOW` |
| 429 | `RATE_LIMITED` | `too many requests` | `the faucet rate (GATEWAY_FAUCET_RATE) is spent`, or the principal budget |
| 503 | `CORE_UNAVAILABLE` | `the core config is not loaded yet` | |
| 504 | `OUTCOME_UNKNOWN` | `the core did not answer in time` | retry with the same key; the retry also takes a faucet token |

Plus 4.1 and 4.2. In mode 1, `GATEWAY_FAUCET_MAX_AMOUNT` is `assetId:amount,...` (each amount at most 92233720368.54775807, or the gateway does not start); an asset without an entry cannot be deposited
or withdrawn through the lane. `GATEWAY_FAUCET_RATE` (1/s) is per user; its burst is `GATEWAY_FAUCET_BURST` (a positive integer;
default: one period's count, so "60/min" alone allows 60 at once and "60/min" with burst 1 allows one per second).

Legacy mode `1` deposits each capped asset's cap at registration. All registration modes use a request
id derived from the user and asset (never random). A deposit whose outcome is unknown is not
sent again, and `funded` is `false`: no deposit rather than two.

A registration deposit that the core refuses for now (`START_CHECK`, `EXCHANGE_PAUSED`, `EXCHANGE_FULL`, or the exchange is
not set up yet) or that could not be sent is made up without the client doing anything. The register answer does not wait for it and
says `funded` `false`; the gateway sends the same deposit again after 1, 2, 4, 8 and 15 seconds, and after that at the
user's next login. `CORE_BEHIND`, every other refusal and an unknown outcome are final: the deposit is not sent again. A
refusal is taken as "not booked" only when the request went to the core once; after a leader change it can go twice, and
its outcome is then unknown. The metric `gateway_register_funding_unknown` counts the deposits whose end is not known.

A user can request a separate deposit only if the manual limit allows it. Each
funding deposit is one of the requests the core remembers (section 3).

## 8. Operator endpoints

Served on the admin bind only (`/ready/edge` excepted), from the moment the process binds. Exact paths, `GET` only (`/maintenance` of `oe-stream`
excepted), no query string (other
methods 405, other paths, a sub-path or a trailing slash included, 404, a query string, even an empty `?`, 400; plain
text).

### /health

200 when the media driver is connected and the duty thread's heartbeat is younger than its watchdog bound, else 503.
JSON:

```json
{"status":"UP","process":"oe-gateway","version":"...","build":"...","clusterTools":"...",
 "moneySchema":{"version":15,"sha256":"..."},
 "driver":{"mode":"external","dir":"...","timeoutMs":10000,"reclaimed":false,"connected":true,"conductorHeartbeatAgeMs":12},
 "duty":{"heartbeatAgeMs":1,"watchdogMs":5000,"idleMode":"backoff","maxCycleUs":310,"iterations":123456},
 "session":{"connected":true,"registered":true,"epoch":1,"leader":0,"keepaliveAgeMs":420},
 "config":{"loaded":true,"version":4,"asOfLogPosition":81920,"gateOpen":true,"timeoutStreak":0},
 "storage":{"starved":false,"starvedSeconds":0},
 "treasuryLane":"off",
 "auth":{"modes":["api-key","demo"],"hashQueue":0,"hashQueueCapacity":32,"userIdConflicts":0},
 "history":{"state":"...","ageMs":420,"stale":false,"cause":null,"eventSeq":88230,"probedAgoMs":800,"queue":0,"queueCapacity":64},
 "ready":true,"conditions":{"driver_connected":true,"session_registered":true},"aeronErrors":0,"logDropped":0,
 "settings":{"GATEWAY_PRINCIPAL_RATE":{"value":"50/s","source":"default"}}}
```

`status` is `STARTING` (no driver yet), `UP` or `STALLED`. `oe-stream` has `events:{gapOpen, headProbeAgeMs}` in place
of `storage` and `treasuryLane`, and `config:{loaded, version, asOfLogPosition}`. Secrets in `settings` are redacted.

`config.version` is the version of the core's config the process serves from (`null` until the core has recorded one),
`asOfLogPosition` the core log position that config is as of (`null` until a report was read). The process reads the config again whenever the core announces
a newer record; client connections stay open. A risk or limits change moves the position and may leave the version.

### /ready

200 `{"ready":true,"trustedProxies":"matched","failing":[]}` or 503
`{"ready":false,"trustedProxies":"matched","failing":["session_registered","gate_open"]}`.

`core_version` (and `match_version` of `oe-marketdata`) fails when the last frame of the core (the matching engine)
carried a schema version this build does not read. The answer then also says why, here and in `/health`:
`"reasons":{"core_version":"the core sends money schema version 16, this build reads version 15 only"}`. Nothing of such a
frame is read. The first frame of this build's version clears it.

`trustedProxies` (`oe-gateway`, `oe-stream`, `oe-marketdata`) is information and never decides readiness: `none` (no
list is configured), `no_requests` (no request whose client source was read has arrived yet), `unmatched` (such requests
arrived and none came from an address in `<P>_TRUSTED_PROXIES`: the list is probably wrong, and all clients behind the
proxy share one quota), `matched` (at least one did). `oe-gateway` reads the source on register, login, lookups of
tokens it has not cached and `/ready/edge`.

- `oe-gateway`: `driver_connected`, `storage_space`, `session_connected`, `session_registered`, `core_version`,
  `config_loaded` (core config version above 0), `gate_open` (global gate; a gate closed by nothing but
  `START_CHECK` fails it only after 5 s), `keepalive_fresh` (`GATEWAY_READY_STALE_MS` 3000),
  `timeout_streak` (fewer than `GATEWAY_READY_TIMEOUT_STREAK` 5 deadlines missed in a row), `public_listener`.
- `oe-gateway` also serves `/ready/session` (`driver_connected`, `session_connected`, `session_registered`,
  `core_version`): route on it
  to keep cancels and balance reads reachable while the gate is closed.
- `oe-marketdata` serves `/ready/session` and `/ready/book` too.
- `oe-stream`: `driver_connected`, `session_registered`, `core_version`, `event_gap` (no unresolved gap), `head_probe_fresh`
  (`STREAM_READY_STALE_MS` 15000), `ws_listener`. A closed gate does not affect it.

### /maintenance/core, /maintenance/matchingEngine (`oe-stream`)

Tells the viewers of the `engine` frame that a cluster is being updated. Whoever runs the update sends it; `oe-stream`
never infers it.

- `PUT` with `Content-Type: application/json` (no parameter) and `{"nodeId":1,"ttlSeconds":90}`: 204. `nodeId` is a member
  id of that cluster's node list (`STREAM_CORE_NODE_ENDPOINTS`, `STREAM_ME_NODE_ENDPOINTS`), or `null` when no node is away
  for the update at the moment. `ttlSeconds` is an integer from 1 to 900. Both keys are required, each once, and no other
  key is taken. A second `PUT` replaces the first; `sinceUs` in the frame stays the first one's until the notice ends.
- `DELETE`, no body: 204, also when there is no notice.

The notice ends `ttlSeconds` after the last `PUT` unless it is sent again. It is kept in memory: after a restart of
`oe-stream` the next `PUT` brings it back. Every instance has its own, so send it to each. A new notice, its end and its
withdrawal each let an `engine` frame out, under the frame's rate cap.

| Status | When |
|---|---|
| 400 | a query string, another Content-Type, a body that is not exactly the two keys, a value out of range, an unknown node, a `DELETE` with a body |
| 403 | the request does not come from a loopback address |
| 404 | another path under `/maintenance`, or a cluster with no node list |
| 405 | a method other than `PUT` and `DELETE` |
| 413 | a body over 1024 bytes |

Every call under `/maintenance`, taken or refused, is one line of the process log with its answer.

### /ready/edge (public listener)

Served on the public listener (not the admin bind) of `oe-gateway`, `oe-stream` and `oe-marketdata`, for a load
balancer's health check of one backend. The answer has `ready` and `failing` as in `/ready`, without `trustedProxies` and `reasons`, plus `"environment":"<id>"` when
`<P>_ENVIRONMENT_ID` (`MD_ENVIRONMENT_ID`) is set: `{"ready":true,"environment":"demo","failing":[]}`. `GET` only
(405), no query string (400). On `oe-gateway` it is counted as route `ready_edge` and has its own per-source budget
(`GATEWAY_EDGE_READY_SOURCE_RATE`/`_BURST`, 10/s 20: a 429 `RATE_LIMITED` with `Retry-After` past it, counted in
`edge_ready_rate_limited_total`).

- `oe-gateway`: every `/ready` condition except `gate_open`. The gate is global: a closed gate is answered by the
  routes themselves (503, order entry closed), and cancels, balance reads and withdrawals stay reachable (withdrawals not while the reason
  is `START_CHECK` or `CORE_BEHIND`; `NO_MATCHING` stops none of them).
- `oe-stream`: its `/ready`.
- `oe-marketdata`: `driver_connected`, `me_session`, `match_version`. Never `book_fresh`: a stale book is marked in its own frames.

### /metrics

Prometheus text, prefix `gateway_` or `stream_`. Among them: `requests_total{route,code}`, `principal_rate_limited_total`,
`read_cache_hits_total`, `cancel_reoffered_not_open_total`, `outcome_unknown_total`, `reoffers_total`,
`late_replies_total`, `snapshot_count_mismatch_total`, `history_reads_total{query,result,cause}` (query adds `trail` and `movements`; causes add `epoch`, `stale`), `history_age_ms`, `user_id_conflict_total`, `core_not_owner_total{cause}` (`order`, `credential`; any rise of `credential` means the gateway's core credential may not act for its users), `inflight`, `ready`,
`ready_condition{name}`; for the stream `resync_total{reason}`, `ws_closed_total{code}`, `ws_closed_at_bound_total`,
`ws_closed_at_total_bound_total`, `ws_queued_bytes`,
`ws_queue_high_water`, `watermark`, `window_first_seq`, `users_cached`.

Order latency (`oe-gateway`, routes `create`, `cancel` and `amend`; buckets 1, 1.5, 2, 3, 5 and 7 per decade from
100 µs to 7 s, then 10 s and `+Inf`; all times on one monotonic clock):

- `order_latency_seconds{route,outcome}` (histogram): from the moment the whole request was read to the answer.
  `outcome="core"` is every request handed to the core session, whatever came back (the reply, a 504, a 503, a 500);
  `outcome="local"` is a request refused before the core (validation, auth, rate limit, a full command ring). Use
  `outcome="core"` for the order path's latency: the local refusals are mostly sub-millisecond and would pull it down.
- `order_stage_seconds{route,stage}` (histogram), only for requests the core replied to: `queue` from the request read
  to the command taken into the core session (validation, auth and the command ring included), `core` from there to
  the reply (offers and re-offers included), `local` from the reply to the answer.
- `order_latency_window_max_seconds{route,outcome}` and `order_stage_window_max_seconds{route,stage}` (gauges): the
  largest value of the last 10 seconds, kept per one-second slot. A read resets nothing, so any number of scrapers see
  the same value. A value is in every scrape made in the next 9 seconds or more after it was recorded: with scrapes
  at most 9 s apart, no spike is missed. With longer scrape intervals a short spike can fall between two scrapes (the
  histogram still counts it).
- `order_latency_anomalies_total` (counter): core replies whose timestamps were out of order; no stage is recorded for
  them. Expected to stay 0.

## 9. Market data (`oe-marketdata`)

Public, no credential. The WebSocket is exactly `/ws`; a plain HTTP request to it, a query string or another path is 404.

A connection follows one market at a time: a new `subscribe` replaces the market, and `refresh` sends the state of the
followed market again (`NOT_SUBSCRIBED` for another one). `subscribe` with a `marketId` outside 1 to 500 is answered with
`UNKNOWN_MARKET`. After a `subscribe` the server sends `SUBSCRIPTION_CONFIRMED`, `TICKER_STATS`, `TICKERS`,
`BOOK_SNAPSHOT`, `TRADES_BATCH` and `CANDLE_HISTORY`, then the changes. While the market history has not been readable
since the start, it sends the `BOOK_SNAPSHOT` and an `ERROR` with code `HISTORY_UNAVAILABLE` instead.

The `TICKERS` of a new connection, a `subscribe` and a `refresh` names every market that ever traded. Each later one is
sent when something changed, at most every `MD_TICKERS_INTERVAL_MS`, and names only the markets whose entry changed:
replace those entries and keep the others.

Client frames on `/ws` are JSON objects with exactly these keys: `{"action":"subscribe","marketId":N}`,
`{"action":"refresh","marketId":N}` (`marketId` a JSON integer up to 9223372036854775807; a larger one is refused, never clamped) and `{"action":"ping"}`. Any other key, a missing
`marketId`, a key named twice or anything that is not one JSON object is answered with an `ERROR` frame
(`BAD_REQUEST`, naming what was wrong) and not acted on.

The public market data WebSocket of `oe-marketdata` sends trades in `TRADES_BATCH` frames: the recent tape on
subscribe, then each flush of live trades. Every entry of `trades` has the same shape in both. When the operator
configures a retention window for the tape, trades older than it are removed from the stored tape (the candles are
kept).

```json
{"tradeId":"105","journalSeq":210,"price":"15002","quantity":"0.05","tradeCount":1,"side":"BUY","timestamp":1700000140000000}
```

| Field | Meaning |
|---|---|
| `tradeId` | the trade's id (a string) |
| `journalSeq` | the matching engine's journal sequence of the trade record (a JSON integer); the same trade always carries the same value, on the tape and live |
| `price`, `quantity` | decimal strings |
| `tradeCount` | always 1 |
| `side` | the taker's side, `BUY` or `SELL` |
| `timestamp` | the trade's time in the matching engine's journal (epoch µs) |

A `BOOK_SNAPSHOT` frame is `{"type","marketId","bids":[{"price","quantity","orderCount"}],"asks":[...],"bookVersion",
"timestamp"}`, at most 20 levels a side, with `"stale":true` when the book is not current.

A `BOOK_DELTA` frame is `{"type","marketId","changes":[{"price","quantity","orderCount","side","updateType"}],
"bookVersion","fromVersion","timestamp"}`. It applies to the book whose `bookVersion` equals its `fromVersion`; `bookVersion`
is the one version of a book, and the two sides have none of their own. `side` is `BID` or `ASK`, `updateType` is `NEW_LEVEL`, `UPDATE_LEVEL` or
`DELETE_LEVEL`.

Every `timestamp` of the market data frames is epoch microseconds: a trade's and a ticker's (`TICKER_STATS`, each
entry of `TICKERS`) are the matching engine's journal time of the newest trade; `BOOK_SNAPSHOT` and `BOOK_DELTA` carry
the matching engine's sending time of the book frame; the envelope `timestamp` of `TRADES_BATCH` and `TICKERS`, and
`PONG`'s, is the time `oe-marketdata` sent the frame. A candle's `time` (`CANDLE_HISTORY`, `CANDLE_UPDATE`,
`GET /api/candles`) is its bucket start in epoch microseconds. A `timestamp` of 0 on a ticker means the market has no
trade yet.

### GET /api/candles

`GET /api/candles?marketId=1&interval=1m&limit=100` answers `{"marketId":1,"interval":"1m","candles":[...]}`, the newest
candles in time order. Each candle is `{"time","open","high","low","close","volume","tradeCount"}`. All three parameters
are required: `marketId` 1 to 500, `interval` one of `1m`, `5m`, `15m`, `1h`, `4h`, `1d`, `limit` a positive integer,
lowered to `MD_CANDLES_LIMIT_MAX` (500) when above it.

| Status | `code` | When |
|---|---|---|
| 400 | `VALIDATION` | a parameter is missing, unknown, given twice or out of range |
| 405 | `METHOD_NOT_ALLOWED` | a method other than `GET` and `OPTIONS` |
| 429 | `RATE_LIMITED` | the source's request budget (`MD_RATE_CONNECT`) or its connection limit is reached |
| 503 | `HISTORY_BUSY` | too many candle requests are waiting |
| 503 | `HISTORY_UNAVAILABLE` | the market history cannot be read |

## 10. FIX 4.4 inbound messages (codec)

The FIX codec (`fix/`, `oe_fix_codec`) decodes a FIX 4.4 session strictly. A message takes exactly the tags FIX 4.4
makes required for it plus the tags the gateway acts on. A required tag is checked for format even when the gateway
then does not act on it. Every other tag that 4.4 defines for the message, header tags included, is refused with a
session Reject, SessionRejectReason 2 ("not supported"), whatever its value. A tag 4.4 does not define for the message
is also refused (2), and a tag outside 4.4 is refused (0). A missing required tag is refused (1) and a repeated tag
(13). Nothing is taken and dropped.

The 4.4 required sets come from the FIX 4.4 data dictionaries of QuickFIX (`spec/FIX44.xml`) and QuickFIX/J
(`quickfixj-messages-fix44`, `FIX44.xml`). The sets are the fields marked `required='Y'`, with required components
expanded. Both dictionaries mark the Instrument component required on NewOrderSingle, OrderCancelRequest and
OrderStatusRequest. Inside it, QuickFIX/J marks Symbol (55) required, while QuickFIX marks it optional. The gateway
requires Symbol on all three messages, and Symbol is the one Instrument field it takes. HandlInst (21) is optional in
4.4 and is refused.

| Message | Required (4.4) | Required (gateway) | Optional, taken | Refused, for example |
|---|---|---|---|---|
| Standard header | 49, 56, 34, 52 (8, 9, 35 frame the message) | | 43 PossDupFlag, 122 OrigSendingTime | 50, 57, 142, 143, 97, 115, 128, 369, 347 |
| Logon `A` | 98, 108 | 554 Password | 141, 553, 789, 9001, 9005 | 464, 95/96, 383, 384 |
| Heartbeat `0` | | | 112 | header optional tags only |
| TestRequest `1` | 112 | | | header optional tags only |
| ResendRequest `2` | 7, 16 | | | header optional tags only |
| Reject `3` | 45 | | | 371, 372, 373, 58, 354/355 |
| SequenceReset `4` | 36 | | 123 | header optional tags only |
| Logout `5` | | | | 58, 354/355 |
| NewOrderSingle `D` | 11, 55, 54, 60, 40 | 38 OrderQty, 59 TimeInForce | 1, 18, 111, 44, 99, 126 | 21 HandlInst, 58, 526, 583, 15, 48, 110, 152, 432, 453, ... |
| OrderCancelRequest `F` | 11, 41, 55, 54, 60 | | 37, 1 | 38, 152, 48, 58, 66, 526, 583, 586, 453, ... |
| OrderStatusRequest `H` | 11, 55, 54 | | 37, 790, 1 | 48, 22, 526, 583, 453, ... |
| OrderMassStatusRequest `AF` | 584, 585 | | 55, 54, 1 | 48, 336, 453, 625, ... |

A client's Reject and Logout take their required tags only: no session layer acts on a reason, a referenced tag or
a text, so those are refused. The gateway's own Reject and Logout carry them. The gateway acts on neither TransactTime (60, because the core stamps the order) nor the Symbol and Side of a cancel or
status request (the order is named by its ids). These tags are still required and are checked for format.
`fix/Fix44Table.cpp` holds the full refused list of every message.
