#!/usr/bin/env python3
"""oe-marketdata's trade path through the real binary (T1): an ME-journal-shaped Aeron archive (the cluster-tools
JournalArchiveFixture on the pinned aeron-all jar), a throwaway PostgreSQL container holding the market history, and
oe-marketdata in the driver mode given. No ME cluster: the book path has no session, the trade path does not need one.

Cases (each prints PASS/FAIL lines; a control build must fail with its text):
  exactly_once    the writer killed twice inside a commit (the test build pauses each commit before
                  COMMIT and prints a line; the test kills -9 on it); md_trades equals the journal's trade set by
                  trade id, md_candles equals a recomputation, md_state.last_journal_seq is the last record
  epoch           a history of genesis A, then a journal of genesis B: EPOCH_MISMATCH with
                  `market history belongs to another genesis`, no row written, the book path serves; after the reset
                  (the md_* relations truncated with the service stopped) a clean start on B
  purged          the records after the committed cursor purged from the archive: the halt
                  JOURNAL_PREFIX_PURGED, nothing stored, nothing handed to the live path; the reset starts a partial
                  history: first_journal_seq above 1 and md_history_partial 1
  schema          a frame of journal schema 3 at the next record: the halt SOURCE_SCHEMA, nothing of it
                  stored
  journal_update  an archive that goes from journal version 2 to 3 at an engine update (a new recording): followed
                  across the change by a running service, by a restart before it and by a restart after it, trades of
                  both versions stored, a record 6 (MarketAdded) between trades only advances the sequence, the added
                  market's trades follow; then the whole archive read again from its start gives the same history
  market_added_v2 a record 6 under journal version 2: the halt SOURCE_SCHEMA, the cursor stays before it
  second_instance a second oe-marketdata on the same database exits 75 with
                  `market history writer lock is held` before its public port opens; the first is untouched
  added_market    trades of a market outside MD_EXPECTED_MARKETS on a running service: stored once under its own id
                  with the other markets' trades, no halt, served on /ws and /api/candles with no restart; after a
                  restart with the same MD_EXPECTED_MARKETS it is served from its stored rows
  unknown_market  a trade of a market id outside 1..64: the halt UNKNOWN_MARKET, neither stored nor skipped
  stored_tail_lost  the engine lost trades that are stored and gives their ids again: the halt HISTORY_CONFLICT names the
                  first such record, nothing is committed, a restart finds it again; after marketdata-reset the history
                  holds only what happened
  live            the public trade surface: twice, the service started with the market history frozen: a subscriber
                  gets the book and one ERROR HISTORY_UNAVAILABLE naming tape, candles, ticker, no handshake TICKERS,
                  no series, and GET /api/candles is 503; when the history returns the trade path starts and every
                  connection gets a fresh initial state (TICKERS included) from the stored history; live trades
                  then reach the subscriber as TRADES_BATCH, TICKER_STATS and CANDLE_UPDATE, no tradeId twice, none
                  missing; GET /api/candles equals a recomputation from the trade set; the CORS preflight of the
                  listed origin is accepted, another refused

usage: md_trade_it.py --bin-dir <dir> --work <dir> --image <postgres image> --aeron-jar <aeron-all.jar>
                      --fixture-src <JournalArchiveFixture.java> --fixture-dir <mejournal fixtures>
                      --mode embedded|external [--binary <name>] <case>
"""
import argparse
import base64
import json
import os
import secrets
import shutil
import signal
import socket
import struct
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request

SECRET = "00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff"
EPOCH_A = 7
EPOCH_B = 8
TS0 = 1_790_000_000_000_000  # epoch microseconds: the ME journal's clusterTimeUs
NEVER = 900_000  # trade ids above this one belong to records an engine member lost and wrote again
INTERVALS = (60, 300, 900, 3600, 14400, 86400)


class Failure(Exception):
    pass


class Inconclusive(Exception):
    pass


def check(cond, what):
    if not cond:
        raise Failure(what)


def free_port():
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def http(port, path):
    try:
        with urllib.request.urlopen(f"http://127.0.0.1:{port}{path}", timeout=3) as resp:
            return resp.status, resp.read().decode()
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode()
    except OSError as e:
        return 0, str(e)


def wait_until(cond, timeout, step=0.05):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        v = cond()
        if v:
            return v
        time.sleep(step)
    return cond()


def http_full(port, path, method="GET", headers=None):
    req = urllib.request.Request(f"http://127.0.0.1:{port}{path}", method=method, headers=headers or {})
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            return resp.status, resp.read().decode(), dict(resp.headers)
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode(), dict(e.headers)
    except OSError as e:
        return 0, str(e), {}


def money(units, scale=8):
    """The service's decimal text: an exact integer of 10^-scale units, cut to 8 fraction digits toward zero."""
    neg = units < 0
    u = abs(units)
    u = u // 10 ** (scale - 8) if scale > 8 else u * 10 ** (8 - scale)
    whole, frac = divmod(u, 10 ** 8)
    text = str(whole)
    if frac:
        text += "." + f"{frac:08d}".rstrip("0")
    return ("-" if neg and u else "") + text


class Ws:
    """A minimal WebSocket client (RFC 6455, text frames, masked client frames; answers the server's pings)."""

    def __init__(self, port, path="/ws"):
        self.sock = socket.create_connection(("127.0.0.1", port), timeout=5)
        key = base64.b64encode(os.urandom(16)).decode()
        self.sock.sendall((f"GET {path} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nUpgrade: websocket\r\n"
                           f"Connection: Upgrade\r\nSec-WebSocket-Key: {key}\r\nSec-WebSocket-Version: 13\r\n\r\n").encode())
        head = b""
        while b"\r\n\r\n" not in head:
            chunk = self.sock.recv(4096)
            if not chunk:
                break
            head += chunk
        self.status_line = head.split(b"\r\n", 1)[0].decode()
        check(" 101 " in self.status_line, f"/ws upgrade: {self.status_line}")
        self.buffer = head.split(b"\r\n\r\n", 1)[1] if b"\r\n\r\n" in head else b""
        self.frames = []

    def _send(self, op, payload):
        mask = os.urandom(4)
        n = len(payload)
        header = bytes([0x80 | op]) + (bytes([0x80 | n]) if n < 126 else bytes([0x80 | 126]) + struct.pack(">H", n))
        self.sock.sendall(header + mask + bytes(b ^ mask[i % 4] for i, b in enumerate(payload)))

    def send(self, obj):
        self._send(0x1, json.dumps(obj).encode())

    def _read(self, n):
        while len(self.buffer) < n:
            chunk = self.sock.recv(65536)
            if not chunk:
                raise Failure("the WebSocket closed")
            self.buffer += chunk
        out, self.buffer = self.buffer[:n], self.buffer[n:]
        return out

    def recv(self, timeout=10):
        """The next text frame, or None when none came within `timeout` seconds."""
        self.sock.settimeout(timeout)
        try:
            while True:
                b0, b1 = self._read(2)
                n = b1 & 0x7F
                if n == 126:
                    n = struct.unpack(">H", self._read(2))[0]
                elif n == 127:
                    n = struct.unpack(">Q", self._read(8))[0]
                payload = self._read(n)
                op = b0 & 0x0F
                if op == 0x1:
                    frame = json.loads(payload.decode())
                    self.frames.append(frame)
                    return frame
                if op == 0x8:
                    raise Failure("the WebSocket closed")
                if op == 0x9:
                    self._send(0xA, payload)
        except socket.timeout:
            return None

    def until(self, wanted, timeout=20):
        """The next text frame `wanted` accepts; the ones before it are read and passed over."""
        end = time.time() + timeout
        while time.time() < end:
            frame = self.recv(1)
            if frame is not None and wanted(frame):
                return frame
        raise Failure(f"no such frame within {timeout} s; the last ones: {self.frames[-5:]}")

    def drain(self, quiet=1.0):
        out = []
        while True:
            f = self.recv(quiet)
            if f is None:
                return out
            out.append(f)

    def close(self):
        self.sock.close()


# ---- journal records (schema 4, versions 2 and 3): record 1 Trade (block 109), record 2 Terminal (block 62) and, from
# version 3, record 6 MarketAdded (block 72)

def trade_frame(seq, epoch, trade_id, market, price, qty, taker_is_buy, ts, schema=4, version=3):
    head = struct.pack("<HHHH", 109, 1, schema, version)
    block = struct.pack("<qqqqi", seq, epoch, 64 * seq, trade_id, market)
    block += struct.pack("<qqqq", 900001, 900002, 900003, 900004)  # the parties: marker values, never read
    block += struct.pack("<qqBq", price, qty, 1 if taker_is_buy else 0, ts)
    block += struct.pack("<qq", 900005, 900006)
    assert len(head + block) == 117
    return head + block


def terminal_frame(seq, epoch, version=3):
    head = struct.pack("<HHHH", 62, 2, 4, version)
    block = struct.pack("<qqqqqiBqqB", seq, epoch, 64 * seq, 900007, 900008, 1, 3, TS0, 900009, 0)
    block += b"\x00" * (62 - len(block))
    return head + block[:62]


def market_added_frame(seq, epoch, market, version=3):
    head = struct.pack("<HHHH", 72, 6, 4, version)
    block = struct.pack("<qqqIi16sqqq", seq, epoch, 64 * seq, 2, market, b"NEW-USD", 1, 10**15, 1)
    assert len(head + block) == 80
    return head + block


class Journal:
    """What the test appended, so the expected trade set is known exactly."""

    def __init__(self, ts0=TS0):
        self.trades = {}  # seq -> (market, trade_id, price, qty, taker_is_buy, ts)
        self.head = 0
        self.ts0 = ts0

    def trade(self, seq, epoch, trade_id, market=1, schema=4, version=3):
        price = 100_000_000 * (40_000 + (seq * 37) % 900)
        qty = 1_000_000 * (1 + (seq * 13) % 500)
        ts = self.ts0 + seq * 7_000_000 + seq % 1000  # a sub-millisecond part the API keeps (epoch microseconds)
        buy = seq % 2 == 0
        if schema == 4:
            self.trades[seq] = (market, trade_id, price, qty, buy, ts)
        return trade_frame(seq, epoch, trade_id, market, price, qty, buy, ts, schema, version)


def expected_candles(trades):
    """md_candles recomputed from the trade set (journal order): {(market, interval, bucket): row}."""
    out = {}
    for seq in sorted(trades):
        market, trade_id, price, qty, _, ts = trades[seq]
        for interval in INTERVALS:
            width = interval * 1_000_000
            key = (market, interval, ts // width * width)
            if key not in out:
                out[key] = [price, price, price, price, 0, 0, 0, 0]
            row = out[key]
            row[1] = max(row[1], price)
            row[2] = min(row[2], price)
            row[3] = price
            row[4] += qty
            row[5] += price * qty
            row[6] += 1
            row[7] = trade_id
    return {k: tuple(v) for k, v in out.items()}


# ---- the pieces

class Postgres:
    def __init__(self, image, work):
        self.name = f"md-trade-it-{os.getpid()}-{secrets.token_hex(3)}"
        self.admin_password = secrets.token_hex(16)
        self.password = secrets.token_hex(16)
        self.password_file = os.path.join(work, "md-writer-password")
        with open(self.password_file, "w") as f:
            f.write(self.password + "\n")
        subprocess.run(["docker", "run", "-d", "--rm", "--name", self.name, "-e", "POSTGRES_USER=admin", "-e",
                        f"POSTGRES_PASSWORD={self.admin_password}", "-e", "POSTGRES_DB=postgres", "-p",
                        "127.0.0.1::5432", image], check=True, capture_output=True, text=True)
        ok = wait_until(lambda: subprocess.run(["docker", "exec", self.name, "pg_isready", "-U", "admin", "-h",
                                                "127.0.0.1"], capture_output=True).returncode == 0, 60, 0.3)
        check(ok, "postgres did not become ready")
        out = subprocess.run(["docker", "port", self.name, "5432/tcp"], check=True, capture_output=True, text=True)
        self.port = out.stdout.strip().splitlines()[0].rsplit(":", 1)[1]
        # the console's part (B5): the writer role and its database, and the pruner role the retention file grants to
        # (the writer has no CREATEROLE)
        self.sql("postgres", f"CREATE ROLE oe_marketdata_writer LOGIN PASSWORD '{self.password}'")
        self.sql("postgres", "CREATE ROLE oe_history_pruner NOLOGIN")
        self.sql("postgres", "CREATE DATABASE r01_marketdata OWNER oe_marketdata_writer")
        self.url = f"postgresql://127.0.0.1:{self.port}/r01_marketdata"

    def sql(self, db, statement):
        out = subprocess.run(["docker", "exec", "-e", f"PGPASSWORD={self.admin_password}", self.name, "psql", "-h",
                              "127.0.0.1", "-U", "admin", "-d", db, "-At", "-v", "ON_ERROR_STOP=1", "-c", statement],
                             capture_output=True, text=True)
        check(out.returncode == 0, f"psql {statement[:80]}: {out.stderr}")
        return out.stdout.strip()

    def md(self, statement):
        return self.sql("r01_marketdata", statement)

    def pause(self):
        subprocess.run(["docker", "pause", self.name], check=True, capture_output=True)

    def unpause(self):
        subprocess.run(["docker", "unpause", self.name], capture_output=True)

    def reset(self):
        # the console's marketdata-reset and the genesis reset, the service stopped first
        self.md("TRUNCATE md_trades, md_candles, md_state")

    def close(self):
        self.unpause()
        subprocess.run(["docker", "rm", "-f", self.name], capture_output=True)


class Archive:
    """One JournalArchiveFixture: a MediaDriver and an Archive in a JVM, driven over stdin/stdout."""

    def __init__(self, ctx, name, port=None):
        self.ctx = ctx
        self.port = port or free_port()
        self.dir = tempfile.mkdtemp(prefix=f"md-trade-it-{name}-", dir="/dev/shm")
        log = open(os.path.join(ctx.work, f"archive-{name}.log"), "w")
        self.proc = subprocess.Popen(["java", "--add-opens", "java.base/jdk.internal.misc=ALL-UNNAMED", "-Xmx512m", "-cp", f"{ctx.jar}:{ctx.classes}", "JournalArchiveFixture",
                                      os.path.join(self.dir, "aeron"), os.path.join(self.dir, "archive"),
                                      str(self.port), ctx.fixture_dir], stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                     stderr=log, text=True, bufsize=1)
        ready = self.proc.stdout.readline().strip()
        check(ready.startswith("READY"), f"the archive fixture did not start: {ready}")
        self.record(1)

    def record(self, first, genesis=0):
        """Opens a recording named as the engine names it: after its first record and the genesis (0: none yet)."""
        return self.cmd(f"RECORD aeron:ipc?term-length=64k|alias=mej.v1.s{first}.g{genesis}")

    def cmd(self, line):
        self.proc.stdin.write(line + "\n")
        self.proc.stdin.flush()
        answer = self.proc.stdout.readline().strip()
        check(not answer.startswith("ERROR") and answer, f"archive {line[:40]}: {answer}")
        return answer

    def append(self, frame):
        return self.cmd("HEX " + frame.hex())

    def purge(self, position, timeout=20):
        """Purges below position once the stopped reader's replay has ended.

        A reader with a credential sends no StopReplay (a journal archive refuses it): its replay ends when the archive
        misses the subscriber, about 5 s after the stop. Until then the archive refuses the purge.
        """
        start = time.monotonic()
        while True:
            try:
                return f"{self.cmd(f'PURGE {position}')} after {time.monotonic() - start:.1f} s"
            except Failure as e:
                if "replay in progress" not in str(e) or time.monotonic() - start > timeout:
                    raise
                time.sleep(0.25)

    def close(self):
        if self.proc.poll() is None:
            try:
                self.cmd("QUIT")
            except Exception:
                pass
            try:
                self.proc.wait(10)
            except subprocess.TimeoutExpired:
                self.proc.kill()
        shutil.rmtree(self.dir, ignore_errors=True)


class Md:
    def __init__(self, ctx, name, binary, archive, pg, extra=None, instance=1):
        self.ctx = ctx
        self.name = name
        self.admin = free_port()
        self.public = free_port()
        env = {"PATH": os.environ.get("PATH", "/usr/bin:/bin")}
        env.update({
            "MD_DRIVER_MODE": ctx.mode,
            "MD_DRIVER_TIMEOUT_MS": "5000",
            "MD_INSTANCE_ID": str(instance),
            "MD_ME_CLUSTER_ADDRESSES": "127.0.0.1",
            "MD_ME_PORT_BASE": str(free_port()),
            "CLUSTER_PORT_STRIDE": "0",
            "MD_ME_EGRESS_ENDPOINT": f"127.0.0.1:{free_port()}",
            "ME_AUTH_CREDENTIAL": f"7:GATEWAY:{SECRET}",
            "MD_ME_JOURNAL_ARCHIVES": f"127.0.0.1:{archive.port}",
            "MD_JOURNAL_CONTROL_STREAM": "4010",
            "MD_JOURNAL_STREAM": "4001",
            "MD_JOURNAL_CHANNEL": "aeron:ipc",
            "MD_REPLAY_STREAM": "9101",
            "MD_JOURNAL_MTU": "1408",
            "MD_LOCAL_HOST": "127.0.0.1",
            "MD_PUBLIC_BIND": f"127.0.0.1:{self.public}",
            "MD_ADMIN_BIND": f"127.0.0.1:{self.admin}",
            "MD_TRUSTED_PROXIES": "127.0.0.1",
            "MD_PG_URL": pg.url,
            "MD_PG_USER": "oe_marketdata_writer",
            "MD_PG_PASSWORD_FILE": pg.password_file,
            "MD_CORS_ORIGINS": "none",
            "MD_EXPECTED_MARKETS": "1,2,3",
            "MD_ARCHIVE_TIMEOUT_MS": "5000",
            "MD_SOURCE_PROBE_MS": "1000",
            "MD_GAP_RESCAN_MS": "1000",
            "MD_COMMIT_INTERVAL_MS": "50",
            "MD_COMMIT_BATCH": "64",
        })
        if ctx.mode == "embedded":
            env["MD_DRIVER_DIR"] = ctx.driver_parent
        else:
            env["AERON_DIR"] = ctx.aeron_dir
        env.update(extra or {})
        self.log_path = os.path.join(ctx.work, f"md-{name}.log")
        self.log = open(self.log_path, "w")
        self.proc = subprocess.Popen([os.path.join(ctx.bin_dir, binary)], env=env, stdout=self.log,
                                     stderr=subprocess.STDOUT, start_new_session=True)
        ctx.mds.append(self)

    def text(self):
        with open(self.log_path) as f:
            return f.read()

    def health(self):
        status, body = http(self.admin, "/health")
        if status not in (200, 503):
            return None
        try:
            return json.loads(body)
        except ValueError:
            return None

    def trades(self):
        h = self.health()
        return None if h is None else h.get("trades")

    def wait_started(self, timeout=30):
        ok = wait_until(lambda: (self.trades() or {}).get("started"), timeout, 0.1)
        check(ok, f"{self.name}: the trade path did not start:\n{self.text()[-3000:]}")

    def wait_committed(self, seq, timeout=60):
        ok = wait_until(lambda: (self.trades() or {}).get("committedSeq") == seq, timeout, 0.1)
        check(ok, f"{self.name}: committedSeq {(self.trades() or {}).get('committedSeq')} never reached {seq}:\n"
                  f"{json.dumps(self.trades())}\n{self.text()[-3000:]}")

    def wait_halt(self, kind, timeout=30):
        ok = wait_until(lambda: kind in ((self.trades() or {}).get("halts") or []), timeout, 0.1)
        check(ok, f"{self.name}: no halt {kind}: {json.dumps(self.trades())}\n{self.text()[-3000:]}")

    def wait_halt_or_commit(self, kind, seq, timeout=20):
        """Waits for the halt, or for the cursor to reach `seq` (what a build without the rule does); the caller
        checks the stored rows first (a control's text), then the halt."""
        def done():
            t = self.trades() or {}
            return kind in (t.get("halts") or []) or t.get("committedSeq", 0) >= seq
        wait_until(done, timeout, 0.1)
        time.sleep(1)  # anything a build without the rule commits, it commits by now

    def kill(self):
        if self.proc.poll() is None:
            os.killpg(self.proc.pid, signal.SIGKILL)
            self.proc.wait()

    def stop(self):
        if self.proc.poll() is None:
            self.proc.send_signal(signal.SIGTERM)
            try:
                code = self.proc.wait(20)
            except subprocess.TimeoutExpired:
                self.kill()
                raise Failure(f"{self.name}: did not stop on SIGTERM")
            check(code == 0, f"{self.name}: SIGTERM exit {code}:\n{self.text()[-3000:]}")


class Ctx:
    def __init__(self, args):
        self.bin_dir = args.bin_dir
        self.work = args.work
        self.mode = args.mode
        self.jar = args.aeron_jar
        self.fixture_dir = args.fixture_dir
        self.binary = args.binary
        self.classes = os.path.join(self.work, "classes")
        self.mds = []
        self.archives = []
        self.driver = None
        self.driver_parent = tempfile.mkdtemp(prefix="md-trade-it-drv-", dir="/dev/shm")
        self.aeron_dir = os.path.join(self.driver_parent, "aeron")
        out = subprocess.run(["javac", "-proc:none", "-d", self.classes, "-cp", self.jar, args.fixture_src],
                             capture_output=True, text=True)
        check(out.returncode == 0, f"the archive fixture does not compile: {out.stderr}")
        if self.mode == "external":
            log = open(os.path.join(self.work, "driver.log"), "w+")
            self.driver = subprocess.Popen([os.path.join(self.bin_dir, "gw_test_media_driver"), self.aeron_dir],
                                           stdout=log, stderr=subprocess.STDOUT, start_new_session=True)
            ok = wait_until(lambda: "driver ready" in open(log.name).read(), 15)
            check(ok, "the test media driver did not start")
        self.pg = Postgres(args.image, self.work)

    def archive(self, name, port=None):
        a = Archive(self, name, port)
        self.archives.append(a)
        return a

    def md(self, name, archive, binary=None, extra=None, instance=1):
        return Md(self, name, binary or self.binary, archive, self.pg, extra, instance)

    def stored(self):
        """md_trades as {trade_id: (market, price, qty, buy, ts, seq)}, failing on a trade id stored twice."""
        rows = self.pg.md("SELECT market_id, trade_id, price, quantity, taker_is_buy::int, executed_at_us, journal_seq "
                          "FROM md_trades ORDER BY journal_seq")
        out = {}
        for line in filter(None, rows.splitlines()):
            m, tid, p, q, b, ts, seq = (int(x) for x in line.split("|"))
            if tid in out:
                raise Failure(f"duplicate trade {tid}")
            out[tid] = (m, p, q, b == 1, ts, seq)
        return out

    def check_trade_set(self, journal):
        stored = self.stored()
        want = {v[1]: (v[0], v[2], v[3], v[4], v[5], seq) for seq, v in journal.trades.items()}
        never = sorted(t for t in stored if t > NEVER and t not in want)
        if never:
            raise Failure(f"trades that never happened are stored: {never[:3]}")
        for tid in sorted(want):
            if tid not in stored:
                raise Failure(f"missing trade {tid}")
            check(stored[tid] == want[tid], f"trade {tid} differs: stored {stored[tid]}, journal {want[tid]}")
        for tid in sorted(stored):
            if tid not in want:
                raise Failure(f"duplicate trade {tid} (not in the journal's trade set)")
        rows = self.pg.md("SELECT market_id, interval_s, bucket_start_us, open, high, low, close, volume_base, "
                          "volume_quote, trade_count, last_trade_id FROM md_candles")
        got = {}
        for line in filter(None, rows.splitlines()):
            v = [int(x) for x in line.split("|")]
            got[(v[0], v[1], v[2])] = tuple(v[3:])
        check(got == expected_candles(journal.trades), "candles differ from a recomputation from the trade set")
        return len(want)

    def cleanup(self):
        for m in self.mds:
            m.kill()
            m.log.close()
        for a in self.archives:
            a.close()
        if self.driver and self.driver.poll() is None:
            self.driver.terminate()
            self.driver.wait()
        self.pg.close()
        shutil.rmtree(self.driver_parent, ignore_errors=True)


def append_records(archive, journal, first, last, epoch, market_of=lambda seq: 1, trade_id_of=lambda seq: seq,
                   version=3):
    for seq in range(first, last + 1):
        if seq % 5 == 0:
            archive.append(terminal_frame(seq, epoch, version))  # a record 2: only the sequence advances
        else:
            archive.append(journal.trade(seq, epoch, trade_id_of(seq), market_of(seq), version=version))
    journal.head = last


# ---- cases

def case_exactly_once(ctx):
    a = ctx.archive("a")
    j = Journal()
    append_records(a, j, 1, 120, EPOCH_A)
    kills = 0
    cursors = []
    for round_no in (1, 2):
        # the first commits of the process go through (64 records each), the next one is killed inside
        pause = {"MDTC_COMMIT_PAUSE_MS": "4000", "MDTC_COMMIT_PAUSE_SKIP": str(3 - round_no)}
        md = ctx.md(f"kill-{round_no}", a, extra=pause)
        md.wait_started()
        first = j.head + 1
        append_records(a, j, first, first + 150, EPOCH_A)
        seen = wait_until(lambda: "paused 4000 ms before COMMIT" in md.text(), 30)
        check(seen, f"round {round_no}: no commit pause line (is this the MD_TC_COMMIT_PAUSE build?):\n{md.text()[-2000:]}")
        pending = (md.trades() or {}).get("pending", 0)
        md.kill()
        kills += 1
        cursors.append(int(ctx.pg.md("SELECT last_journal_seq FROM md_state")))
        print(f"PASS round {round_no}: killed -9 inside a commit ({pending} records read and not committed, cursor "
              f"{cursors[-1]})")
    if kills < 2:
        raise Inconclusive("writer was never killed")
    check(0 < cursors[0] < cursors[1] < j.head, f"the kills did not fall between commits: cursors {cursors}")
    md = ctx.md("final", a)
    md.wait_started()
    append_records(a, j, j.head + 1, j.head + 80, EPOCH_A)
    md.wait_committed(j.head)
    n = ctx.check_trade_set(j)
    check(int(ctx.pg.md("SELECT last_journal_seq FROM md_state")) == j.head, "md_state.last_journal_seq is not the head")
    print(f"PASS restarts {kills}: md_trades equals the journal's {n} trades by trade id; candles equal a recomputation")
    _, metrics = http(md.admin, "/metrics")
    check(f"\nmd_journal_seq {j.head}\n" in metrics, "md_journal_seq is not the committed cursor")
    md.stop()


def case_epoch(ctx):
    a = ctx.archive("genesis-a")
    ja = Journal()
    append_records(a, ja, 1, 50, EPOCH_A)
    md = ctx.md("a", a)
    md.wait_started()
    md.wait_committed(50)
    md.stop()
    a.close()
    b = ctx.archive("genesis-b")
    jb = Journal()
    append_records(b, jb, 1, 80, EPOCH_B, trade_id_of=lambda seq: 100_000 + seq)
    md = ctx.md("b-halted", b)
    md.wait_started()
    md.wait_halt_or_commit("EPOCH_MISMATCH", 80)
    time.sleep(2)  # nothing is written while parked
    stored = ctx.stored()
    if any(tid >= 100_000 for tid in stored):
        raise Failure("trades of two genesis epochs in one history")
    md.wait_halt("EPOCH_MISMATCH")
    check("market history belongs to another genesis" in md.text(), "no `market history belongs to another genesis` line")
    check(len(stored) == len(ja.trades) and ctx.pg.md("SELECT me_epoch || ':' || last_journal_seq FROM md_state") ==
          f"{EPOCH_A}:50", f"the parked writer wrote: {ctx.pg.md('SELECT * FROM md_state')}")
    status, body = http(md.admin, "/ready")
    check(status == 503 and "no_halt" in json.loads(body)["failing"], f"/ready {status} {body}")
    check(md.trades()["liveEmitted"] == 0, "a trade went to the live path under the halt")
    ws = socket.create_connection(("127.0.0.1", md.public), timeout=5)  # the book path serves: the public port is open
    ws.close()
    print("PASS parked: EPOCH_MISMATCH, `market history belongs to another genesis`, no row written, /ready not ready "
          "on no_halt, the public port serves")
    md.stop()
    ctx.pg.reset()
    md = ctx.md("b-clean", b)
    md.wait_started()
    md.wait_committed(80)
    check(not md.trades()["halts"], f"halts after the reset: {md.trades()['halts']}")
    check(ctx.pg.md("SELECT me_epoch || ':' || first_journal_seq FROM md_state") == f"{EPOCH_B}:1", "state after reset")
    ctx.check_trade_set(jb)
    print("PASS after the reset: a clean start on the new genesis, its trades exactly")
    md.stop()


def case_purged(ctx):
    a = ctx.archive("a")
    j = Journal()
    a.cmd(f"SYNTH 1 100 {EPOCH_A}")
    md = ctx.md("first", a)
    md.wait_started()
    md.wait_committed(100)
    md.stop()
    a.cmd(f"SYNTH 101 9000 {EPOCH_A}")
    purged = a.purge(1048576)
    print(f"archive: {purged}")
    md = ctx.md("purged", a)
    md.wait_started()
    md.wait_halt_or_commit("JOURNAL_PREFIX_PURGED", 9100)
    time.sleep(2)
    above = int(ctx.pg.md("SELECT count(*) FROM md_trades WHERE journal_seq > 100"))
    if above:
        raise Failure("trades skipped over a purged prefix")
    md.wait_halt("JOURNAL_PREFIX_PURGED")
    check(int(ctx.pg.md("SELECT last_journal_seq FROM md_state")) == 100, "the cursor moved under the halt")
    check(md.trades()["liveEmitted"] == 0, "a trade went to the live path under the halt")
    print(f"PASS halt JOURNAL_PREFIX_PURGED: {md.trades()['haltDetail']}")
    md.stop()
    ctx.pg.reset()  # marketdata-reset
    md = ctx.md("after-reset", a)
    md.wait_started()
    md.wait_committed(9100)
    first = int(ctx.pg.md("SELECT first_journal_seq FROM md_state"))
    _, metrics = http(md.admin, "/metrics")
    partial = "\nmd_history_partial 1\n" in metrics
    if first <= 1 or not partial:
        raise Failure(f"partial history reported as whole (first_journal_seq {first}, md_history_partial "
                      f"{'1' if partial else '0'})")
    count = int(ctx.pg.md("SELECT count(*) FROM md_trades"))
    check(count == 9100 - first + 1, f"{count} trades stored from {first} to 9100")
    print(f"PASS after marketdata-reset: first_journal_seq {first}, md_history_partial 1, {count} trades")
    md.stop()


def case_schema(ctx):
    a = ctx.archive("a")
    j = Journal()
    append_records(a, j, 1, 20, EPOCH_A)
    a.append(j.trade(21, EPOCH_A, 21, schema=3))
    append_records(a, j, 22, 30, EPOCH_A)
    md = ctx.md("schema", a)
    md.wait_started()
    md.wait_halt_or_commit("SOURCE_SCHEMA", 21)
    if "21" in ctx.pg.md("SELECT trade_id FROM md_trades WHERE trade_id = 21"):
        raise Failure("journal decoded under the wrong schema")
    md.wait_halt("SOURCE_SCHEMA")
    check(int(ctx.pg.md("SELECT last_journal_seq FROM md_state")) == 20, "the cursor is not 20 under the halt")
    print(f"PASS halt SOURCE_SCHEMA: {md.trades()['haltDetail']}")
    md.stop()


def case_journal_update(ctx):
    a = ctx.archive("a")
    j = Journal()

    def settled(md, last, what):
        md.wait_committed(last)
        check(not md.trades()["halts"], f"{what}: a halt is set: {md.trades()}")
        ctx.check_trade_set(j)
        print(f"PASS {what}: every trade up to journalSeq {last} stored once")

    def add_market(market):
        j.head += 1
        a.append(market_added_frame(j.head, EPOCH_A, market))

    append_records(a, j, 1, 20, EPOCH_A, version=2)
    md = ctx.md("version-2", a)
    md.wait_started()
    settled(md, 20, "version 2")
    md.stop()
    md = ctx.md("across", a)  # a restart on the version 2 side
    md.wait_started()
    append_records(a, j, 21, 33, EPOCH_A, version=2)
    settled(md, 33, "restarted before the update, version 2")
    a.cmd("STOP")  # the engine update: its next build records version 3 from here
    a.record(34, EPOCH_A)
    append_records(a, j, 34, 42, EPOCH_A)
    settled(md, 42, "the update under a running service, version 3")
    add_market(4)
    append_records(a, j, 44, 58, EPOCH_A, market_of=lambda seq: 4 if seq % 2 else 1)
    settled(md, 58, "record 6 between trades, and the added market's trades")
    md.stop()
    add_market(5)  # written while the service is down
    append_records(a, j, 60, 70, EPOCH_A, market_of=lambda seq: 5 if seq % 2 else 4)
    md = ctx.md("version-3", a)  # a restart on the version 3 side
    md.wait_started()
    settled(md, 70, "restarted after the update, record 6 first")
    append_records(a, j, 71, 84, EPOCH_A, market_of=lambda seq: 1 + seq % 5)
    settled(md, 84, "and on")
    md.stop()
    ctx.pg.reset()
    md = ctx.md("whole", a)
    md.wait_started()
    settled(md, 84, "the archive of both versions read from its start")
    check(int(ctx.pg.md("SELECT first_journal_seq FROM md_state")) == 1, "the history does not start at 1")
    md.stop()


def case_market_added_v2(ctx):
    a = ctx.archive("a")
    j = Journal()
    append_records(a, j, 1, 20, EPOCH_A, version=2)
    a.append(market_added_frame(21, EPOCH_A, 4, version=2))
    append_records(a, j, 22, 30, EPOCH_A, version=2)
    md = ctx.md("market-added-v2", a)
    md.wait_started()
    md.wait_halt("SOURCE_SCHEMA")
    md.wait_committed(20)
    time.sleep(1)  # anything it would commit past the halt, it commits by now
    check(int(ctx.pg.md("SELECT last_journal_seq FROM md_state")) == 20, "the cursor is not 20 under the halt")
    check(ctx.pg.md("SELECT count(*) FROM md_trades WHERE journal_seq > 20") == "0", "a trade after the halt is stored")
    detail = md.trades()["haltDetail"]
    check("template" in detail, f"refused for another reason: {detail}")
    print(f"PASS halt SOURCE_SCHEMA: {detail}")
    md.stop()


def case_second_instance(ctx):
    a = ctx.archive("a")
    j = Journal()
    append_records(a, j, 1, 40, EPOCH_A)
    first = ctx.md("first", a)
    first.wait_started()
    first.wait_committed(40)
    second = ctx.md("second", a, instance=2)
    try:
        code = second.proc.wait(20)
    except subprocess.TimeoutExpired:
        code = None
    if code is None:
        raise Failure("two market history writers")
    check(code == 75, f"the second exited {code}, expected 75:\n{second.text()}")
    check("market history writer lock is held" in second.text(), f"no lock text:\n{second.text()}")
    check("listening" not in second.text() and http(second.public, "/")[0] == 0,
          f"the second bound a listener before it refused:\n{second.text()}")
    append_records(a, j, 41, 60, EPOCH_A)
    first.wait_committed(60)
    check(first.proc.poll() is None, "the first writer is gone")
    ctx.check_trade_set(j)
    print("PASS the second exits 75 with `market history writer lock is held` before its public port; the first goes on")
    first.stop()


def case_added_market(ctx):
    a = ctx.archive("a")
    j = Journal()
    append_records(a, j, 1, 10, EPOCH_A)

    def round_of(name, market, last, what):
        """A client asks for `market` before anything of it exists; its trades then arrive on that subscription."""
        md = ctx.md(name, a)
        md.wait_started()
        client = Ws(md.public)
        client.send({"action": "subscribe", "marketId": market})
        book = client.until(lambda f: f.get("type") == "BOOK_SNAPSHOT")
        check(book["marketId"] == market and book["stale"] is True and book["bids"] == [] and book["asks"] == [],
              f"{what}: not an empty stale book: {book}")
        query = f"/api/candles?marketId={market}&interval=1m&limit=500"
        status, body = http(md.public, query)
        check(status == 200 and json.loads(body)["candles"] == [], f"{what}: candles before any trade {status} {body}")
        books = json.loads(http(md.admin, "/health")[1])["books"]
        check(str(market) not in books, f"{what}: asking put market {market} on /health: {books}")
        append_records(a, j, j.head + 1, last, EPOCH_A, market_of=lambda seq: market if seq % 2 else 1)
        live = client.until(lambda f: f.get("type") == "TRADES_BATCH" and f.get("trades"))
        check(live["marketId"] == market and live["trades"][0]["tradeId"] == expected_tape(j, market, 50)[0],
              f"{what}: the first trades did not reach the subscription: {live}")
        md.wait_committed(last)
        check(not md.trades()["halts"], f"a halt is set: {md.trades()}")
        ctx.check_trade_set(j)
        check(str(market) in json.loads(http(md.admin, "/health")[1])["books"], f"{what}: market {market} not on /health")
        status, body = http(md.public, query)
        check(status == 200 and json.loads(body)["candles"] == candles_json(j, market, 60, 500), f"{what}: {status} {body}")
        client.close()
        return md

    round_of("running", 4, 40, "running").stop()
    print("PASS market 4, outside MD_EXPECTED_MARKETS, stored and served with no restart, on a subscription made before it")
    md = round_of("restarted", 5, 70, "restarted")
    again = Ws(md.public)
    again.send({"action": "subscribe", "marketId": 4})
    tape = again.until(lambda f: f.get("type") == "TRADES_BATCH" and f.get("marketId") == 4)
    check([t["tradeId"] for t in tape["trades"]] == expected_tape(j, 4, 50), f"restarted: tape {tape}")
    print("PASS after a restart market 4 is served from its stored rows, and market 5 on a subscription made before it")
    again.close()
    md.stop()


def case_unknown_market(ctx):
    a = ctx.archive("a")
    j = Journal()
    append_records(a, j, 1, 10, EPOCH_A)
    a.append(j.trade(11, EPOCH_A, 11, market=65))
    append_records(a, j, 12, 14, EPOCH_A)
    md = ctx.md("halted", a)
    md.wait_started()
    md.wait_halt_or_commit("UNKNOWN_MARKET", 11)
    if ctx.pg.md("SELECT count(*) FROM md_trades WHERE trade_id = 11") != "0":
        raise Failure("trade stored for a market id outside 1..64")
    md.wait_halt("UNKNOWN_MARKET")
    check(int(ctx.pg.md("SELECT last_journal_seq FROM md_state")) == 10, "the cursor is not 10 under the halt")
    print(f"PASS halt UNKNOWN_MARKET: {md.trades()['haltDetail']}")
    md.stop()


def trade_ids(frames):
    """The tradeIds of the TRADES_BATCH frames in the order sent; `trade <id> sent twice to one connection`."""
    seen = []
    for f in frames:
        if f.get("type") == "TRADES_BATCH":
            for t in f["trades"]:
                if t["tradeId"] in seen:
                    raise Failure(f"trade {t['tradeId']} sent twice to one connection")
                seen.append(t["tradeId"])
    return seen


def expected_tape(journal, market, last):
    return [str(v[1]) for seq, v in sorted(journal.trades.items()) if v[0] == market][-last:]


def candles_json(journal, market, interval, limit):
    rows = sorted((k[2], v) for k, v in expected_candles(journal.trades).items() if k[0] == market and k[1] == interval)
    return [{"time": b, "open": money(v[0]), "high": money(v[1]), "low": money(v[2]), "close": money(v[3]),
             "volume": money(v[4]), "tradeCount": v[6]} for b, v in rows[-limit:]]


def case_live(ctx):
    a = ctx.archive("a")
    # trades of the last hours, so the 24 h ticker (as of the wall clock) holds them
    j = Journal(ts0=(int(time.time() * 1000) - 3 * 3_600_000) // 60_000 * 60_000 * 1000)
    market_of = lambda seq: 1 + seq % 3  # noqa: E731
    append_records(a, j, 1, 120, EPOCH_A, market_of=market_of)
    origin = "https://ui.example.test"
    extra = {"MD_CORS_ORIGINS": origin, "MD_PG_STATEMENT_TIMEOUT_MS": "1000", "MD_PG_RETRY_MS": "500",
             "MD_RECENT_TRADES": "20"}
    md = ctx.md("history", a, extra=extra)
    md.wait_started()
    md.wait_committed(120)
    md.stop()
    downs = 0
    for round_no in (1, 2):
        ctx.pg.pause()
        md = ctx.md(f"down-{round_no}", a, extra=extra)
        try:
            ok = wait_until(lambda: http(md.admin, "/health")[0] in (200, 503), 30, 0.1)
            check(ok, f"round {round_no}: no /health:\n{md.text()[-2000:]}")
            check(not (md.trades() or {}).get("started"), f"round {round_no}: the trade path started with the history "
                                                           f"frozen")
            downs += 1
            bare = Ws(md.public)
            sub = Ws(md.public)
            sub.send({"action": "subscribe", "marketId": 1})
            first = sub.drain(1.5)
            if any(f["type"] in ("TRADES_BATCH", "CANDLE_HISTORY", "TICKER_STATS", "TICKERS") for f in first):
                raise Failure("empty series sent without the history")
            types = [f["type"] for f in first]
            check(types == ["SUBSCRIPTION_CONFIRMED", "BOOK_SNAPSHOT", "ERROR"], f"round {round_no}: down at start: {types}")
            check(first[2]["code"] == "HISTORY_UNAVAILABLE" and first[2]["parts"] == ["tape", "candles", "ticker"],
                  f"round {round_no}: {first[2]}")
            check(bare.recv(0.5) is None, f"round {round_no}: handshake TICKERS sent without the history")
            status, body, _ = http_full(md.public, "/api/candles?marketId=1&interval=5m&limit=10")
            if status != 503:
                raise Failure(f"REST candles answered without the history: {status} {body}")
            check(json.loads(body)["code"] == "HISTORY_UNAVAILABLE", f"/api/candles: {body}")
            print(f"PASS round {round_no} history down at start: book + ERROR HISTORY_UNAVAILABLE [tape, candles, "
                  f"ticker], no TICKERS, no series, /api/candles 503")
        finally:
            ctx.pg.unpause()
        md.wait_started(60)
        fresh = []
        while len(fresh) < 5:
            f = sub.recv(15)
            check(f is not None, f"round {round_no}: no fresh initial state after the history returned: {fresh}")
            fresh.append(f)
        check([f["type"] for f in fresh] == ["TICKER_STATS", "TICKERS", "BOOK_SNAPSHOT", "TRADES_BATCH",
                                            "CANDLE_HISTORY"], f"round {round_no}: fresh state {[f['type'] for f in fresh]}")
        hello = bare.recv(15)
        check(hello is not None and hello["type"] == "TICKERS", f"round {round_no}: no TICKERS after the start: {hello}")
        check(trade_ids(fresh) == expected_tape(j, 1, 20), f"round {round_no}: the initial tape is not the stored one: "
                                                          f"{trade_ids(fresh)}")
        check(fresh[4]["candles"] == candles_json(j, 1, 60, 200), f"round {round_no}: the 1m history differs")
        last1 = j.trades[max(seq for seq, v in j.trades.items() if v[0] == 1)]
        check(fresh[0]["marketId"] == 1 and fresh[0]["timestamp"] == last1[5] and fresh[0]["lastPrice"] == money(last1[2]),
              f"round {round_no}: TICKER_STATS {fresh[0]}")
        # every trade's timestamp is the journal's clusterTimeUs as is: epoch microseconds, never rounded to ms
        late = [t for t in fresh[3]["trades"] if t["timestamp"] != j.trades[t["journalSeq"]][5]]
        check(not late and fresh[3]["trades"], f"round {round_no}: trade timestamps are not the journal's microseconds: "
                                               f"{late}")
        # live trades: each once, none missing
        first_new = j.head + 1
        append_records(a, j, first_new, first_new + 59, EPOCH_A, market_of=market_of)
        md.wait_committed(j.head)
        want = [str(v[1]) for seq, v in sorted(j.trades.items()) if v[0] == 1 and seq >= first_new]
        def live_seen():
            sub.drain(0.3)
            ids = trade_ids(sub.frames)
            return all(t in ids for t in want)
        check(wait_until(live_seen, 20, 0.1), f"round {round_no}: live trades missing: "
                                               f"{[t for t in want if t not in trade_ids(sub.frames)]}")
        ids = trade_ids(sub.frames)
        check(ids[-len(want):] == want, f"round {round_no}: live trades out of journal order")
        wrong = [t for f in fresh + sub.frames if f.get("type") == "TRADES_BATCH" for t in f["trades"]
                 if str(j.trades.get(t.get("journalSeq"), (None, None))[1]) != t["tradeId"]]
        check(not wrong, f"round {round_no}: tape entries whose journalSeq is not their trade's record: {wrong[:3]}")
        kinds = {f["type"] for f in sub.frames[8:]}
        check({"TRADES_BATCH", "TICKER_STATS", "CANDLE_UPDATE"} <= kinds, f"round {round_no}: live frames {kinds}")
        status, body, headers = http_full(md.public, "/api/candles?marketId=1&interval=5m&limit=500",
                                          headers={"Origin": origin})
        check(status == 200, f"/api/candles {status} {body}")
        got = json.loads(body)
        check(got["marketId"] == 1 and got["interval"] == "5m", f"/api/candles envelope {body[:200]}")
        check(got["candles"] == candles_json(j, 1, 300, 500), "/api/candles differs from a recomputation")
        check(headers.get("Access-Control-Allow-Origin") == origin, f"/api/candles CORS header {headers}")
        status, _, headers = http_full(md.public, "/api/candles", "OPTIONS", {"Origin": origin,
                                       "Access-Control-Request-Method": "GET"})
        if status != 204:
            raise Failure("preflight refused for the UI origin")
        status, _, _ = http_full(md.public, "/api/candles", "OPTIONS", {"Origin": "https://other.example.test"})
        check(status == 403, f"a preflight from another origin: {status}")
        print(f"PASS round {round_no}: fresh initial state from the stored history, {len(want)} live trades once each "
              f"in journal order, /api/candles equals a recomputation, CORS")
        bare.close()
        sub.close()
        md.stop()
    if downs < 2:
        raise Inconclusive("market history was never down")
    ctx.check_trade_set(j)


def lost_tail(archive, last, restart, head):
    """An archive as a member leaves it that lost the end of its log: the older recording holds 1..last, but from
    `restart` on those records never happened; the newer one starts there and holds what happened. Returns the journal."""
    j = Journal()
    append_records(archive, j, 1, restart - 1, EPOCH_A)
    append_records(archive, Journal(), restart, last, EPOCH_A, trade_id_of=lambda seq: NEVER + seq)
    archive.cmd("STOP")
    archive.record(restart, EPOCH_A)
    append_records(archive, j, restart, head, EPOCH_A)
    return j


def case_replaced_tail(ctx):
    a = ctx.archive("a")
    j = lost_tail(a, 110, 91, 130)
    md = ctx.md("replaced", a)
    md.wait_started()
    md.wait_committed(130)
    n = ctx.check_trade_set(j)
    check(not md.trades()["halts"], f"a halt is set: {md.trades()}")
    print(f"PASS the 20 records the newer recording replaced are never read: {n} trades, each one that happened")
    md.stop()


def case_stored_tail_lost(ctx):
    a = ctx.archive("a")
    j = Journal()
    append_records(a, j, 1, 50, EPOCH_A)
    append_records(a, Journal(), 51, 60, EPOCH_A)  # stored below, then lost by the engine
    md = ctx.md("before", a)
    md.wait_started()
    md.wait_committed(60)
    a.cmd("STOP")
    a.record(51, EPOCH_A)
    for seq in range(51, 61):
        a.append(terminal_frame(seq, EPOCH_A))
    append_records(a, j, 61, 80, EPOCH_A, trade_id_of=lambda seq: seq - 10)
    rows = "SELECT count(*) || ' ' || (SELECT last_journal_seq FROM md_state) FROM md_trades"
    before = ctx.pg.md(rows)
    for md in (md, None):
        if md is None:
            md = ctx.md("restarted", a)
        wait_until(lambda: md.proc.poll() is not None or
                   "HISTORY_CONFLICT" in ((md.trades() or {}).get("halts") or []), 30, 0.1)
        check(md.proc.poll() is None, f"the service stopped instead of naming the conflict: {md.text()[-1500:]}")
        md.wait_halt("HISTORY_CONFLICT")
        detail = md.trades()["haltDetail"]
        check(detail.startswith("journalSeq 61 is trade 51 of market 1 (") and "stored already from journalSeq 51" in
              detail, f"the first wrong record is not named: {detail}")
        time.sleep(1)
        check(ctx.pg.md(rows) == before, f"the history moved under the halt: {before} to {ctx.pg.md(rows)}")
        check("another writer" not in md.text(), f"reported as another writer: {md.text()[-1500:]}")
        md.stop()
    print(f"PASS halt HISTORY_CONFLICT, again after a restart: {detail}")
    ctx.pg.reset()  # marketdata-reset
    md = ctx.md("after-reset", a)
    md.wait_started()
    md.wait_committed(80)
    n = ctx.check_trade_set(j)
    print(f"PASS after marketdata-reset: {n} trades, each one that happened")
    md.stop()


def case_newer_while_reading(ctx):
    a = ctx.archive("a")
    j = Journal()
    append_records(a, j, 1, 60, EPOCH_A)
    md = ctx.md("reading", a)
    md.wait_started()
    md.wait_committed(60)
    a.cmd("STOP")  # the member goes on in a new recording of the same archive
    a.record(61, EPOCH_A)
    append_records(a, j, 61, 80, EPOCH_A)
    md.wait_committed(80)
    ctx.check_trade_set(j)
    print("PASS a newer recording that goes on where the older one ended: every trade once")
    port = a.port
    a.proc.kill()  # the member dies; it comes back with records it had written, some of them lost
    a.proc.wait()
    b = ctx.archive("a-again", port)
    j = Journal()
    append_records(b, j, 1, 60, EPOCH_A)
    b.cmd("STOP")
    b.record(61, EPOCH_A)
    append_records(b, j, 61, 99, EPOCH_A)
    append_records(b, Journal(), 100, 140, EPOCH_A, trade_id_of=lambda seq: NEVER + seq)
    b.cmd("STOP")
    b.record(100, EPOCH_A)
    append_records(b, j, 100, 160, EPOCH_A)
    md.wait_committed(160)
    ctx.check_trade_set(j)
    check(not md.trades()["halts"], f"a halt is set: {md.trades()}")
    print("PASS the archive restarted under the reader with a newer recording that replaces the end of the one it read")
    md.stop()


def case_source_waits(ctx):
    a = ctx.archive("a")
    b = ctx.archive("b")
    j = Journal()
    append_records(a, j, 1, 40, EPOCH_A)
    append_records(b, Journal(), 1, 40, EPOCH_A)
    both = {"MD_ME_JOURNAL_ARCHIVES": f"127.0.0.1:{a.port},127.0.0.1:{b.port}"}
    md = ctx.md("two", a, extra=both)
    md.wait_started()
    md.wait_committed(40)
    a.cmd("STOP")  # and no newer recording: nobody knows where that will start
    append_records(b, j, 41, 60, EPOCH_A)
    if not wait_until(lambda: (md.trades() or {}).get("committedSeq") == 60, 30, 0.1):
        raise Failure(f"the other source was not read while the first one waits: {json.dumps(md.trades())}")
    ok = wait_until(lambda: "gives no record for now: newest_stopped" in md.text(), 10, 0.1)
    check(ok, f"the wait is not named in the log:\n{md.text()[-2000:]}")
    check(md.trades()["sources"][0].startswith("WAITING newest_stopped"), f"not on /health: {md.trades()['sources']}")
    print("PASS a source that gives nothing for now is left, named, and the other one read")
    b.cmd("STOP")  # now both wait
    ok = wait_until(lambda: all(s.startswith("WAITING") for s in md.trades()["sources"]), 30, 0.1)
    check(ok, f"both sources should wait: {md.trades()['sources']}")
    time.sleep(3)
    t = md.trades()
    check(not t["halts"], f"waiting sources are judged as a halt: {t}")
    check(not t["fresh"], f"the journal reads fresh while no source gives a record: {t}")
    lines = md.text().count("left: gives no record for now")
    a.record(41, EPOCH_A)
    append_records(a, Journal(), 41, 60, EPOCH_A)
    append_records(a, j, 61, 90, EPOCH_A)
    md.wait_committed(90)
    ctx.check_trade_set(j)
    check(lines <= 4, f"{lines} lines about two waiting sources: one per change is enough")
    print("PASS no halt and not fresh while both wait; the first one that gives records again is read on")
    md.stop()


CASES = {
    "replaced_tail": case_replaced_tail,
    "stored_tail_lost": case_stored_tail_lost,
    "newer_while_reading": case_newer_while_reading,
    "source_waits": case_source_waits,
    "live": case_live,
    "exactly_once": case_exactly_once,
    "epoch": case_epoch,
    "purged": case_purged,
    "schema": case_schema,
    "journal_update": case_journal_update,
    "market_added_v2": case_market_added_v2,
    "second_instance": case_second_instance,
    "added_market": case_added_market,
    "unknown_market": case_unknown_market,
}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--bin-dir", required=True)
    parser.add_argument("--work", required=True)
    parser.add_argument("--image", required=True)
    parser.add_argument("--aeron-jar", required=True)
    parser.add_argument("--fixture-src", required=True)
    parser.add_argument("--fixture-dir", required=True)
    parser.add_argument("--mode", choices=["embedded", "external"], required=True)
    parser.add_argument("--binary", default="oe-marketdata")
    parser.add_argument("case", choices=sorted(CASES))
    args = parser.parse_args()
    shutil.rmtree(args.work, ignore_errors=True)
    os.makedirs(args.work)
    ctx = None
    try:
        ctx = Ctx(args)
        CASES[args.case](ctx)
        print(f"PASS {args.case} ({args.mode}, {args.binary})")
        return 0
    except Inconclusive as e:
        print(f"INCONCLUSIVE {args.case}: {e}")
        return 1
    except Failure as e:
        print(f"FAIL {args.case}: {e}")
        return 1
    finally:
        if ctx:
            ctx.cleanup()


if __name__ == "__main__":
    sys.exit(main())
