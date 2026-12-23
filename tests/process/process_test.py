#!/usr/bin/env python3
"""Process tests of oe-gateway and oe-stream: exit codes, both media driver modes, the admin endpoints.

Each case starts the real binaries with a clean environment (nothing inherited but PATH) and no core cluster: the
process shell must start, serve /health, /ready (not ready, every failing condition named), /ready/session and
/metrics on the admin bind, stop cleanly on SIGTERM, and exit with its documented code (ExitCodes.h) on every failure
it owns.

usage: process_test.py --bin-dir <build dir> --work <dir> <case> [<case> ...]
       process_test.py --bin-dir <build dir> --work <dir> footprint     (prints RSS, threads and driver dir size)
"""
import argparse
import json
import os
import re
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import pg_settings  # noqa: E402

SECRET = "00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff"
NOTICE = b'{"nodeId":1,"ttlSeconds":90}'
API_KEY = "test-process-key-0001"  # an obviously fake fixture key, written to the work dir per run
GATEWAY_REQUIRED = ["GATEWAY_DRIVER_MODE", "GATEWAY_CORE_INGRESS", "GATEWAY_CORE_INGRESS_CHANNEL",
                    "GATEWAY_CORE_RESPONSE_CHANNEL", "CORE_AUTH_CREDENTIAL", "GATEWAY_INSTANCE_ID", "GATEWAY_HTTP_BIND",
                    "GATEWAY_ADMIN_BIND", "GATEWAY_AUTH_MODES", "GATEWAY_TRUSTED_PROXIES"]
STREAM_REQUIRED = ["STREAM_DRIVER_MODE", "STREAM_CORE_INGRESS", "STREAM_CORE_INGRESS_CHANNEL",
                   "STREAM_CORE_RESPONSE_CHANNEL", "CORE_AUTH_CREDENTIAL", "STREAM_INSTANCE_ID", "STREAM_WS_BIND",
                   "STREAM_ADMIN_BIND", "STREAM_AUTH_MODES", "STREAM_TRUSTED_PROXIES"]
GATEWAY_NOT_READY = ["session_connected", "session_registered", "config_loaded", "gate_open", "keepalive_fresh"]
# no core behind it: not registered, no watermark yet (an unresolved gap), no head probe answered; the WebSocket
# listener accepts
STREAM_NOT_READY = ["session_registered", "event_gap", "head_probe_fresh"]


class Failure(Exception):
    pass


def check(cond, what):
    if not cond:
        raise Failure(what)


def reserve_port():
    """A free loopback port, held: the socket stays bound (never listening) until released, so no later reservation can
    get the same port. Closing a socket that never listened leaves no TIME_WAIT: the process can bind the port at once."""
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.bind(("127.0.0.1", 0))
    return s


class Ctx:
    def __init__(self, bin_dir, work):
        self.bin_dir = bin_dir
        self.work = work
        self.procs = []
        self.reserved = {}  # id(env) -> (env, [held sockets]): the ports of an env, held until its process starts
        self.api_keys = os.path.join(work, "api-keys")
        with open(self.api_keys, "w") as f:
            f.write(f"# test fixture\n{API_KEY}:1001\n")

    def binary(self, name):
        path = os.path.join(self.bin_dir, name)
        check(os.access(path, os.X_OK), f"{path} is not built")
        return path

    def env(self, role, mode, instance=1, driver_dir=None, aeron_dir=None, extra=None):
        p = "GATEWAY" if role == "gateway" else "STREAM"
        # every port this process needs, allocated while all are held (distinct by construction), released together
        # right before its launch (start)
        held = [reserve_port(), reserve_port()]
        public_port, admin_bind_port = (h.getsockname()[1] for h in held)
        others = {h.getsockname()[1] for _, socks in self.reserved.values() for h in socks}
        check(public_port != admin_bind_port and not {public_port, admin_bind_port} & others,
              f"port reservation collided: {public_port}, {admin_bind_port}, held {sorted(others)}")
        env = {"PATH": os.environ.get("PATH", "/usr/bin:/bin")}
        env.update({
            f"{p}_DRIVER_MODE": mode,
            f"{p}_DRIVER_TIMEOUT_MS": "3000",
            f"{p}_CORE_INGRESS": "0=127.0.0.1:1",
            f"{p}_CORE_INGRESS_CHANNEL": "aeron:udp?term-length=64k|mtu=8192",
            f"{p}_CORE_RESPONSE_CHANNEL": "aeron:udp?endpoint=127.0.0.1:0|term-length=64k|mtu=8192",
            "CORE_AUTH_CREDENTIAL": f"7:GATEWAY:{SECRET}",
            f"{p}_INSTANCE_ID": str(instance),
            ("GATEWAY_HTTP_BIND" if role == "gateway" else "STREAM_WS_BIND"): f"127.0.0.1:{public_port}",
            f"{p}_ADMIN_BIND": f"127.0.0.1:{admin_bind_port}",
            f"{p}_TRUSTED_PROXIES": "127.0.0.1",
            f"{p}_AUTH_MODES": "api-key",
            "GATEWAY_API_KEYS_FILE": self.api_keys,
            f"{p}_DUTY_WATCHDOG_MS": "2000",
        })
        if mode == "embedded":
            env[f"{p}_DRIVER_DIR"] = driver_dir
        else:
            env["AERON_DIR"] = aeron_dir
        env.update(extra or {})
        self.reserved[id(env)] = (env, held)
        return env

    def release(self, env):
        _, held = self.reserved.pop(id(env), (None, []))
        for h in held:
            h.close()

    def start(self, args, env, log_name):
        binds = [v for k, v in env.items() if k.endswith("_BIND")]
        check(len(binds) == len(set(binds)), f"two listeners on one address: {binds}")
        self.release(env)  # the reserved ports, freed for this process to bind
        log = open(os.path.join(self.work, log_name), "w+")
        proc = subprocess.Popen(args, env=env, stdout=log, stderr=subprocess.STDOUT, start_new_session=True)
        proc.log = log
        proc.log_path = log.name
        self.procs.append(proc)
        return proc

    def cleanup(self):
        for env, _ in list(self.reserved.values()):
            self.release(env)
        for proc in self.procs:
            if proc.poll() is None:
                proc.kill()
                proc.wait()
            proc.log.close()


def text_of(proc):
    with open(proc.log_path) as f:
        return f.read()


def wait_for_line(proc, needle, timeout):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if needle in text_of(proc):
            return True
        if proc.poll() is not None:
            return needle in text_of(proc)
        time.sleep(0.02)
    return False


def wait_exit(proc, timeout):
    try:
        return proc.wait(timeout=timeout)
    except subprocess.TimeoutExpired:
        return None


def http(port, path, method="GET", headers=None, data=None):
    req = urllib.request.Request(f"http://127.0.0.1:{port}{path}", method=method, headers=headers or {}, data=data)
    try:
        with urllib.request.urlopen(req, timeout=3) as resp:
            return resp.status, resp.read().decode()
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode()


def wait_healthy(proc, port, what, timeout=10):
    """/health 200 within `timeout` s ("Aeron client connected" comes before the process is healthy); fails naming
    the last answer, the exit code and the process output."""
    last = None
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline and proc.poll() is None:
        try:
            last = http(port, "/health")
            if last[0] == 200:
                return
        except (urllib.error.URLError, ConnectionError, OSError) as e:
            last = (None, str(e))
        time.sleep(0.05)
    raise Failure(f"{what}: /health not 200 within {timeout} s (last {last}, exit {proc.poll()}):\n{text_of(proc)}")


def admin_port(env):
    for key in ("GATEWAY_ADMIN_BIND", "STREAM_ADMIN_BIND"):
        if key in env:
            return int(env[key].rsplit(":", 1)[1])
    raise Failure("no admin bind")


def thread_names(pid):
    names = []
    for tid in os.listdir(f"/proc/{pid}/task"):
        try:
            with open(f"/proc/{pid}/task/{tid}/comm") as f:
                names.append(f.read().strip())
        except OSError:
            pass
    return names


def tmpfs_parent(ctx, name):
    base = "/dev/shm" if os.path.isdir("/dev/shm") and os.access("/dev/shm", os.W_OK) else ctx.work
    path = tempfile.mkdtemp(prefix=f"gw-test-{name}-", dir=base)
    return path


def start_test_driver(ctx, name):
    parent = tmpfs_parent(ctx, name)
    driver_dir = os.path.join(parent, "aeron")
    proc = ctx.start([ctx.binary("gw_test_media_driver"), driver_dir], {"PATH": os.environ.get("PATH", "")},
                     f"{name}-driver.log")
    check(wait_for_line(proc, "driver ready", 15), f"the test media driver did not start: {text_of(proc)}")
    return proc, driver_dir, parent


def expect_serving(ctx, role, proc, env, mode):
    prefix = "gw" if role == "gateway" else "st"
    process = "oe-gateway" if role == "gateway" else "oe-stream"
    check(wait_for_line(proc, "Aeron client connected", 20), f"{process} did not connect to its driver:\n{text_of(proc)}")
    port = admin_port(env)
    # the line is written before the process counter is registered: /health reads STARTING for those few milliseconds
    end = time.time() + 5
    while time.time() < end and http(port, "/health")[0] != 200:
        time.sleep(0.05)
    status, body = http(port, "/health")
    check(status == 200, f"/health {status}: {body}")
    health = json.loads(body)
    check(health["status"] == "UP", f"/health status {health['status']}")
    check(health["process"] == process, f"/health process {health['process']}")
    check(health["driver"]["mode"] == mode, f"/health driver mode {health['driver']['mode']}")
    check(health["ready"] is False, "/health says ready without a session")
    settings = health["settings"]
    p = "GATEWAY" if role == "gateway" else "STREAM"
    check(settings[f"{p}_DRIVER_MODE"] == {"value": mode, "source": "set"}, f"settings: {settings.get(f'{p}_DRIVER_MODE')}")
    check(settings[f"{p}_IO_THREADS"] == {"value": "2", "source": "default"}, "a default is not shown in /health")
    idle = env.get(f"{p}_IDLE")
    want_idle = {"value": idle, "source": "set"} if idle else {"value": "backoff", "source": "default"}
    check(settings[f"{p}_IDLE"] == want_idle, f"settings: {settings.get(f'{p}_IDLE')}")
    check(health["duty"]["idleMode"] == want_idle["value"], f"/health duty.idleMode {health['duty'].get('idleMode')}")
    check(SECRET not in body, "/health leaks the credential secret")
    status, body = http(port, "/ready")
    check(status == 503, f"/ready {status}: {body}")
    want = GATEWAY_NOT_READY if role == "gateway" else STREAM_NOT_READY
    check(json.loads(body) == {"ready": False, "trustedProxies": "no_requests", "failing": want},
          f"/ready body {body}")
    status, body = http(port, "/ready/session")
    if role == "gateway":
        check(status == 503 and json.loads(body)["failing"] == ["session_connected", "session_registered"],
              f"/ready/session {status} {body}")
    else:
        check(status == 404, f"oe-stream /ready/session {status}")
    status, body = http(port, "/metrics")
    metric = "gateway" if role == "gateway" else "stream"
    check(status == 200 and f"\n{metric}_ready 0\n" in body and f"\n{metric}_up 1\n" in body, f"/metrics {status}")
    status, _ = http(port, "/health", "POST")
    check(status == 405, f"POST /health {status}")
    # GET /ready/edge on the public listener: /ready's names less gate_open (a global gate takes no one backend out)
    public_key = "GATEWAY_HTTP_BIND" if role == "gateway" else "STREAM_WS_BIND"
    public_port = int(env[public_key].rsplit(":", 1)[1])
    status, body = http(public_port, "/ready/edge")
    want_edge = [n for n in want if n != "gate_open"]
    check(status == 503 and json.loads(body) == {"ready": False, "failing": want_edge},
          f"public /ready/edge {status}: {body}")
    # that request came from 127.0.0.1, the listed proxy
    check(json.loads(http(port, "/ready")[1])["trustedProxies"] == "matched", "/ready does not show the listed proxy as seen")
    status, _ = http(public_port, "/ready/edge?x=1")
    check(status == 400, f"public /ready/edge with a query {status}")
    status, _ = http(public_port, "/ready")
    check(status == 404, f"public /ready (admin only) {status}")
    # no node is configured here: neither process takes a maintenance notice
    status, _ = http(port, "/maintenance/core", "PUT", {"Content-Type": "application/json"}, NOTICE)
    check(status == 404, f"PUT /maintenance/core {status}")
    names = thread_names(proc.pid)
    expected = [f"{prefix}-duty", f"{prefix}-admin"]
    if role == "gateway":
        # the public listener serves while the session is not connected: auth needs no core
        public = int(env["GATEWAY_HTTP_BIND"].rsplit(":", 1)[1])
        status, body = http(public, "/api/v2/auth/me", headers={"X-API-Key": API_KEY})
        check(status == 200 and json.loads(body) == {"userId": "1001", "username": None}, f"/api/v2/auth/me {status} {body}")
        status, body = http(public, "/api/v2/auth/me")
        check(status == 401 and json.loads(body)["code"] == "UNAUTHORIZED", f"/api/v2/auth/me without a key {status}")
        status, body = http(public, "/health")
        check(status == 404, f"the admin endpoints must not be on the public listener: /health {status}")
        expected += ["gw-io-0", "gw-io-1", "gw-done"]
    for name in expected:
        check(name in names, f"thread {name} missing: {names}")
    # idle past the driver timeout (3 s here): the liveness checks must not read an idle process as dead
    time.sleep(4.5)
    check(proc.poll() is None, f"{process} exited {proc.returncode} while idle:\n{text_of(proc)}")
    status, body = http(port, "/health")
    check(status == 200, f"/health after idling past the driver timeout: {status} {body}")


def stop_clean(proc, what, timeout=10):
    proc.send_signal(signal.SIGTERM)
    code = wait_exit(proc, timeout)
    check(code == 0, f"{what}: SIGTERM exit {code}, expected 0:\n{text_of(proc)}")
    check("stopped (exit 0)" in text_of(proc), f"{what}: no clean stop line")


# ---- cases

def case_config_refused(ctx, role):
    binary = ctx.binary("oe-gateway" if role == "gateway" else "oe-stream")
    proc = ctx.start([binary], {"PATH": os.environ.get("PATH", "")}, f"config-refused-{role}.log")
    code = wait_exit(proc, 10)
    out = text_of(proc)
    check(code == 78, f"exit {code}, expected 78:\n{out}")
    required = GATEWAY_REQUIRED if role == "gateway" else STREAM_REQUIRED
    for key in required:
        check(f"{key} is required" in out, f"{key} not named in one pass:\n{out}")
    check(f"refusing to start: {len(required)} configuration problems (exit 78)" in out, f"refusal line:\n{out}")


def case_config_bad_values(ctx, role):
    p = "GATEWAY" if role == "gateway" else "STREAM"
    parent = tmpfs_parent(ctx, f"bad-{role}")
    extra = {
        f"{p}_INSTANCE_ID": "gw-1",
        f"{p}_CORE_INGRESS_CHANNEL": "aeron:udp?term-length=4m",
        f"{p}_IDLE": "busy",
        f"{p}_TYPO_SETTING": "1",
    }
    needles = [f"{p}_INSTANCE_ID must be a positive integer", f"{p}_CORE_INGRESS_CHANNEL must name term-length and mtu",
               f"{p}_IDLE must be exactly busy_spin, backoff or sleep", f"{p}_TYPO_SETTING is not a setting"]
    if role == "gateway":
        # a value only the session's own check refuses (above the client's 1 h bound) is listed in the same pass
        extra["GATEWAY_REQUEST_TIMEOUT_MS"] = "4000000"
        needles.append("GATEWAY_REQUEST_TIMEOUT_MS: session: requestTimeoutMs must be in 1..3600000")
    env = ctx.env(role, "embedded", driver_dir=parent, extra=extra)
    proc = ctx.start([ctx.binary("oe-gateway" if role == "gateway" else "oe-stream")], env, f"config-bad-{role}.log")
    code = wait_exit(proc, 10)
    out = text_of(proc)
    check(code == 78, f"exit {code}, expected 78:\n{out}")
    for needle in needles:
        check(needle in out, f"missing '{needle}':\n{out}")
    check(f"refusing to start: {len(needles)} configuration problems (exit 78)" in out, f"refusal line:\n{out}")
    check("admin listening" not in out, "the admin listener bound before the configuration was accepted")
    shutil.rmtree(parent, ignore_errors=True)


def case_config_postgres(ctx, role):
    """The refused PostgreSQL inputs, one start each; then every accepted form."""
    binary = ctx.binary("oe-gateway" if role == "gateway" else "oe-stream")
    parent = tmpfs_parent(ctx, f"pg-{role}")

    def run(extra):
        proc = ctx.start([binary], ctx.env(role, "embedded", driver_dir=parent, extra=extra), f"config-pg-{role}.log")
        return wait_exit(proc, 10), text_of(proc)
    names = ["GATEWAY_PG_URL", "GATEWAY_MONEY_PG_URL"] if role == "gateway" else ["GATEWAY_PG_URL"]
    wrong = pg_settings.refused_starts(run, names, True)
    check(wrong is None, wrong)

    passfile = os.path.join(ctx.work, f"oe_{role}.pgpass")
    with open(os.open(passfile, os.O_WRONLY | os.O_CREAT, 0o600), "w") as f:
        f.write(f"*:*:*:*:{pg_settings.MARKER}\n")
    authority = os.path.join(ctx.work, "authority.pem")
    open(authority, "w").close()
    for query in pg_settings.accepted_queries(authority, passfile):
        extra = {"HOME": ctx.work, "GATEWAY_PG_URL": f"postgresql://oe_{role}@127.0.0.1:1/oe_gateway{query}"}
        if role == "gateway":
            extra["GATEWAY_MONEY_PG_URL"] = f"postgresql://oe_gateway@localhost:1/core{query}"
        env = ctx.env(role, "embedded", driver_dir=parent, extra=extra)
        proc = ctx.start([binary], env, f"config-pg-ok-{role}.log")
        wait_healthy(proc, admin_port(env), query)
        check(pg_settings.MARKER not in text_of(proc) + http(admin_port(env), "/health")[1], f"{query}: password printed")
        stop_clean(proc, query)
    shutil.rmtree(parent, ignore_errors=True)


def case_config_auth_files(ctx, role):
    """The credential files of the enabled modes are read at boot, in the same pass as the settings: 78, all named."""
    p = "GATEWAY" if role == "gateway" else "STREAM"
    parent = tmpfs_parent(ctx, f"authfiles-{role}")
    short_secret = os.path.join(ctx.work, "jwt-secret-short")
    with open(short_secret, "w") as f:
        f.write("too-short-test-secret\n")
    missing_keys = os.path.join(ctx.work, "no-such-api-keys")
    extra = {f"{p}_AUTH_MODES": "api-key,jwt", "GATEWAY_API_KEYS_FILE": missing_keys,
             "GATEWAY_JWT_SECRET_FILE": short_secret, f"{p}_IDLE": "spin"}
    needles = [f"GATEWAY_API_KEYS_FILE: cannot read {missing_keys}", "needs at least 32",
               f"{p}_IDLE must be exactly busy_spin, backoff or sleep"]
    env = ctx.env(role, "embedded", driver_dir=parent, extra=extra)
    proc = ctx.start([ctx.binary("oe-gateway" if role == "gateway" else "oe-stream")], env, f"auth-files-{role}.log")
    code = wait_exit(proc, 10)
    out = text_of(proc)
    check(code == 78, f"exit {code}, expected 78:\n{out}")
    for needle in needles:
        check(needle in out, f"missing '{needle}':\n{out}")
    check(f"refusing to start: {len(needles)} configuration problems (exit 78)" in out, f"refusal line:\n{out}")
    check("too-short-test-secret" not in out, "a secret file's content reached the log")
    check("admin listening" not in out, "the admin listener bound before the configuration was accepted")
    # each mode alone: the jwt secret file missing is 78 too
    env = ctx.env(role, "embedded", driver_dir=parent, extra={f"{p}_AUTH_MODES": "jwt",
                                                               "GATEWAY_JWT_SECRET_FILE": missing_keys + "-jwt"})
    env.pop("GATEWAY_API_KEYS_FILE")
    proc = ctx.start([ctx.binary("oe-gateway" if role == "gateway" else "oe-stream")], env, f"auth-files-jwt-{role}.log")
    code = wait_exit(proc, 10)
    out = text_of(proc)
    check(code == 78 and f"GATEWAY_JWT_SECRET_FILE: cannot read {missing_keys}-jwt" in out, f"exit {code}:\n{out}")
    shutil.rmtree(parent, ignore_errors=True)


def case_public_bind_in_use(ctx, role):
    parent = tmpfs_parent(ctx, f"pubbind-{role}")
    blocker = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    blocker.bind(("127.0.0.1", 0))
    blocker.listen(1)
    port = blocker.getsockname()[1]
    env = ctx.env(role, "embedded", driver_dir=parent, extra={"GATEWAY_HTTP_BIND": f"127.0.0.1:{port}"})
    proc = ctx.start([ctx.binary("oe-gateway")], env, f"public-bind-in-use-{role}.log")
    code = wait_exit(proc, 10)
    blocker.close()
    out = text_of(proc)
    check(code == 78, f"exit {code} with the public port taken, expected 78:\n{out}")
    check("GATEWAY_HTTP_BIND" in out, f"the bind failure does not name the setting:\n{out}")
    check("embedded media driver at" not in out, "the driver started before the public bind failed")
    shutil.rmtree(parent, ignore_errors=True)


def case_embedded_start_stop(ctx, role):
    parent = tmpfs_parent(ctx, f"emb-{role}")
    env = ctx.env(role, "embedded", instance=11, driver_dir=parent)
    proc = ctx.start([ctx.binary("oe-gateway" if role == "gateway" else "oe-stream")], env, f"embedded-{role}.log")
    expect_serving(ctx, role, proc, env, "embedded")
    driver_dir = os.path.join(parent, ("oe-gateway-" if role == "gateway" else "oe-stream-") + "11")
    check(os.path.isfile(os.path.join(driver_dir, "cnc.dat")), f"no embedded driver at {driver_dir}")
    stop_clean(proc, f"{role} embedded")
    check(not os.path.exists(driver_dir), f"the embedded driver dir {driver_dir} was left behind")
    shutil.rmtree(parent, ignore_errors=True)


def case_embedded_idle_modes(ctx, role):
    """<P>_IDLE sets the duty thread's policy and the embedded driver's agents: sleep parks 1 ms (Aeron sleep-ns),
    busy_spin spins (Aeron spin); /health and /metrics show the mode in force."""
    p = "GATEWAY" if role == "gateway" else "STREAM"
    metric = "gateway_" if role == "gateway" else "stream_"
    for mode, strategy in (("sleep", "sleep-ns"), ("busy_spin", "spin")):
        parent = tmpfs_parent(ctx, f"idle-{mode}-{role}")
        env = ctx.env(role, "embedded", instance=13, driver_dir=parent, extra={f"{p}_IDLE": mode})
        proc = ctx.start([ctx.binary("oe-gateway" if role == "gateway" else "oe-stream")], env,
                         f"idle-{mode}-{role}.log")
        expect_serving(ctx, role, proc, env, "embedded")
        out = text_of(proc)
        check(f"idle {mode} (strategy {strategy})" in out, f"the driver line does not name {mode}/{strategy}:\n{out}")
        status, body = http(admin_port(env), "/metrics")
        check(status == 200 and f'{metric}idle_mode{{mode="{mode}"}} 1' in body, f"/metrics idle_mode: {status}")
        stop_clean(proc, f"{role} embedded idle {mode}")
        shutil.rmtree(parent, ignore_errors=True)


def case_external_start_stop(ctx, role):
    driver, driver_dir, parent = start_test_driver(ctx, f"ext-{role}")
    env = ctx.env(role, "external", aeron_dir=driver_dir)
    proc = ctx.start([ctx.binary("oe-gateway" if role == "gateway" else "oe-stream")], env, f"external-{role}.log")
    expect_serving(ctx, role, proc, env, "external")
    stop_clean(proc, f"{role} external")
    check(driver.poll() is None, "the host media driver died with the client")
    check(os.path.isfile(os.path.join(driver_dir, "cnc.dat")), "the host media driver dir was removed by the client")
    driver.send_signal(signal.SIGTERM)
    check(wait_exit(driver, 10) == 0, "the test media driver did not stop")
    shutil.rmtree(parent, ignore_errors=True)


def expect_starting(proc, env, role):
    """During the driver wait the admin endpoints answer at once: 503, driver_connected failing, nothing hangs."""
    port = admin_port(env)
    check(wait_for_line(proc, "admin listening", 5), f"the admin listener did not bind:\n{text_of(proc)}")
    asked = time.monotonic()
    status, body = http(port, "/health")
    check(time.monotonic() - asked < 1.0, "/health took over 1 s during the driver wait")
    check(status == 503 and json.loads(body)["status"] == "STARTING", f"/health during the driver wait: {status} {body}")
    check(json.loads(body)["driver"]["connected"] is False, f"/health driver.connected: {body}")
    status, body = http(port, "/ready")
    check(status == 503 and json.loads(body)["failing"][0] == "driver_connected",
          f"/ready during the driver wait: {status} {body}")
    status, body = http(port, "/metrics")
    metric = "gateway" if role == "gateway" else "stream"
    check(status == 200 and f"\n{metric}_driver_connected 0\n" in body, f"/metrics during the driver wait: {status}")


def external_no_driver(ctx, role, name, aeron_dir):
    env = ctx.env(role, "external", aeron_dir=aeron_dir)
    start = time.monotonic()
    proc = ctx.start([ctx.binary("oe-gateway" if role == "gateway" else "oe-stream")], env, f"{name}-{role}.log")
    expect_starting(proc, env, role)
    code = wait_exit(proc, 20)
    elapsed = time.monotonic() - start
    out = text_of(proc)
    check(code == 70, f"exit {code}, expected 70:\n{out}")
    check("no media driver answered" in out, f"no named failure:\n{out}")
    check(elapsed < 3.0 + 1.5, f"took {elapsed:.1f} s for a 3 s driver timeout")


def case_external_without_driver(ctx, role):
    parent = tmpfs_parent(ctx, f"nodrv-{role}")
    external_no_driver(ctx, role, "no-driver", parent)
    shutil.rmtree(parent, ignore_errors=True)


def case_external_aeron_dir_missing(ctx, role):
    # after a reboot, or before aeronmd starts, AERON_DIR does not exist: no driver (70, systemd restarts), not 78
    parent = tmpfs_parent(ctx, f"nodir-{role}")
    missing = os.path.join(parent, "aeron-not-yet")
    external_no_driver(ctx, role, "aeron-dir-missing", missing)
    check(not os.path.exists(missing), "the client created the missing AERON_DIR")
    shutil.rmtree(parent, ignore_errors=True)


def case_external_driver_killed(ctx, role):
    driver, driver_dir, parent = start_test_driver(ctx, f"kill-{role}")
    env = ctx.env(role, "external", aeron_dir=driver_dir)
    proc = ctx.start([ctx.binary("oe-gateway" if role == "gateway" else "oe-stream")], env, f"driver-killed-{role}.log")
    check(wait_for_line(proc, "Aeron client connected", 20), f"did not connect:\n{text_of(proc)}")
    wait_healthy(proc, admin_port(env), "before the driver kill")
    killed = time.monotonic()
    driver.send_signal(signal.SIGKILL)
    code = wait_exit(proc, 20)
    elapsed = time.monotonic() - killed
    check(code == 70, f"exit {code} after the driver was killed, expected 70:\n{text_of(proc)}")
    check(elapsed < 3.0 + 1.5, f"took {elapsed:.1f} s to notice a dead driver with a 3 s timeout")
    # the exit is classified as the supervisor's conductor exits are: the process, the cause, the driver timeout, F3b
    name = "oe-gateway" if role == "gateway" else "oe-stream"
    classified = re.search(rf"^{name} exit 70: (Aeron client fatal error: .+; the driver timeout is 3000 ms|.+) "
                           rf"\(F3b\)$", text_of(proc), re.M)
    check(classified is not None, f"exit 70 without its classification (no '{name} exit 70: ... (F3b)' line):\n"
                                  f"{text_of(proc)}")
    shutil.rmtree(parent, ignore_errors=True)


def case_embedded_same_instance_refused(ctx, role):
    parent = tmpfs_parent(ctx, f"dup-{role}")
    binary = ctx.binary("oe-gateway" if role == "gateway" else "oe-stream")
    first_env = ctx.env(role, "embedded", instance=5, driver_dir=parent)
    first = ctx.start([binary], first_env, f"dup-first-{role}.log")
    check(wait_for_line(first, "Aeron client connected", 20), f"first instance did not start:\n{text_of(first)}")
    wait_healthy(first, admin_port(first_env), "the first instance")  # healthy before the second tries the same id
    second = ctx.start([binary], ctx.env(role, "embedded", instance=5, driver_dir=parent), f"dup-second-{role}.log")
    code = wait_exit(second, 15)
    check(code == 78, f"a second instance with the same id exited {code}, expected 78:\n{text_of(second)}")
    check("embedded media driver" in text_of(second), f"no named refusal:\n{text_of(second)}")
    check(first.poll() is None and http(admin_port(first_env), "/health")[0] == 200, "the first instance was disturbed")
    stop_clean(first, "first instance")
    shutil.rmtree(parent, ignore_errors=True)


def case_maintenance_notice(ctx):
    """oe-stream takes a maintenance notice on the admin bind, logs it, and does not serve the path on the public one."""
    parent = tmpfs_parent(ctx, "notice")
    env = ctx.env("stream", "embedded", instance=22, driver_dir=parent,
                  extra={"STREAM_CORE_NODE_ENDPOINTS": "0@127.0.0.1:1,1@127.0.0.1:1"})
    proc = ctx.start([ctx.binary("oe-stream")], env, "maintenance-notice.log")
    port = admin_port(env)
    wait_healthy(proc, port, "oe-stream")
    public_port = int(env["STREAM_WS_BIND"].rsplit(":", 1)[1])
    kind = {"Content-Type": "application/json"}
    for method, data in (("PUT", None), ("PUT", NOTICE), ("DELETE", None)):
        try:
            status, body = http(public_port, "/maintenance/core", method, kind, data)
        except (urllib.error.URLError, ConnectionError) as e:
            status, body = "closed", str(e)
        # the public listener reads no request body: a request that has one is closed unanswered
        check(status == ("closed" if data else 404), f"public {method} /maintenance/core {data}: {status} {body}")
    check("maintenance:" not in text_of(proc), "a request on the public bind reached the notices")
    for target, method, data, want in (("core", "PUT", NOTICE, 204), ("core", "PUT", b"{}", 400),
                                       ("matchingEngine", "PUT", NOTICE, 404), ("core", "GET", None, 405),
                                       ("core", "DELETE", None, 204)):
        status, body = http(port, f"/maintenance/{target}", method, kind, data)
        check(status == want, f"{method} /maintenance/{target} {data}: {status} {body}, expected {want}")
    lines = [line for line in text_of(proc).splitlines() if " maintenance: " in line]
    check(len(lines) == 5, f"5 calls, log lines {lines}")
    check(http(port, "/health")[0] == 200, "/health after the notices")
    stop_clean(proc, "oe-stream")
    shutil.rmtree(parent, ignore_errors=True)


def case_admin_bind_in_use(ctx, role):
    parent = tmpfs_parent(ctx, f"bind-{role}")
    blocker = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    blocker.bind(("127.0.0.1", 0))
    blocker.listen(1)
    port = blocker.getsockname()[1]
    p = "GATEWAY" if role == "gateway" else "STREAM"
    env = ctx.env(role, "embedded", driver_dir=parent, extra={f"{p}_ADMIN_BIND": f"127.0.0.1:{port}"})
    proc = ctx.start([ctx.binary("oe-gateway" if role == "gateway" else "oe-stream")], env, f"bind-in-use-{role}.log")
    code = wait_exit(proc, 10)
    blocker.close()
    check(code == 78, f"exit {code} with the admin port taken, expected 78:\n{text_of(proc)}")
    check(f"{p}_ADMIN_BIND" in text_of(proc), f"the bind failure does not name the setting:\n{text_of(proc)}")
    check("embedded media driver at" not in text_of(proc), "the driver started before the admin bind failed")
    shutil.rmtree(parent, ignore_errors=True)


def case_duty_stall(ctx, role):
    parent = tmpfs_parent(ctx, f"stall-{role}")
    env = ctx.env(role, "embedded", instance=21, driver_dir=parent)
    binary = ctx.binary("oe-gateway-tc-dutystall" if role == "gateway" else "oe-stream-tc-dutystall")
    proc = ctx.start([binary], env, f"duty-stall-{role}.log")
    check(wait_for_line(proc, "Aeron client connected", 20), f"did not start:\n{text_of(proc)}")
    port = admin_port(env)
    wait_healthy(proc, port, "before the stall")
    time.sleep(0.3)
    stalled_at = time.monotonic()
    proc.send_signal(signal.SIGUSR2)
    seen_503 = False
    while proc.poll() is None and time.monotonic() - stalled_at < 15:
        try:
            status, body = http(port, "/health")
            if status == 503 and '"status":"STALLED"' in body:
                seen_503 = True
        except (urllib.error.URLError, ConnectionError, OSError):
            pass
        time.sleep(0.005)
    code = wait_exit(proc, 5)
    elapsed = time.monotonic() - stalled_at
    out = text_of(proc)
    check(code == 70, f"exit {code} after the duty thread halted, expected 70:\n{out}")
    check("duty heartbeat did not advance" in out, f"no watchdog line:\n{out}")
    check(elapsed >= 2.0, f"exited {elapsed:.2f} s after the stall, before the 2 s watchdog")
    check(seen_503, "/health never read 503 STALLED between the stall and the exit")
    shutil.rmtree(parent, ignore_errors=True)


def footprint(ctx):
    """RSS, threads and driver dir size at idle, per binary and mode (reported, not asserted)."""
    rows = []
    for role in ("gateway", "stream"):
        for mode in ("embedded", "external"):
            driver = None
            parent = None
            if mode == "embedded":
                parent = tmpfs_parent(ctx, f"fp-{role}")
                env = ctx.env(role, "embedded", instance=31, driver_dir=parent)
            else:
                driver, driver_dir, parent = start_test_driver(ctx, f"fp-{role}")
                env = ctx.env(role, "external", aeron_dir=driver_dir)
            proc = ctx.start([ctx.binary("oe-gateway" if role == "gateway" else "oe-stream")], env,
                             f"footprint-{role}-{mode}.log")
            check(wait_for_line(proc, "Aeron client connected", 20), f"did not start:\n{text_of(proc)}")
            time.sleep(5)
            status = {}
            with open(f"/proc/{proc.pid}/status") as f:
                for line in f:
                    key, _, value = line.partition(":")
                    status[key] = value.strip()
            du = subprocess.run(["du", "-sk", parent], capture_output=True, text=True).stdout.split()[0]
            cpu = open(f"/proc/{proc.pid}/stat").read().split()
            ticks = os.sysconf("SC_CLK_TCK")
            rows.append({
                "binary": "oe-gateway" if role == "gateway" else "oe-stream",
                "mode": mode,
                "rss_kib": int(status["VmRSS"].split()[0]),
                "threads": int(status["Threads"]),
                "thread_names": sorted(thread_names(proc.pid)),
                "driver_dir_kib": int(du),
                "cpu_seconds_after_5s_idle": (int(cpu[13]) + int(cpu[14])) / ticks,
            })
            stop_clean(proc, f"footprint {role} {mode}")
            if driver is not None:
                driver.send_signal(signal.SIGTERM)
                wait_exit(driver, 10)
            shutil.rmtree(parent, ignore_errors=True)
    print(json.dumps(rows, indent=2))


def case_command_line(ctx):
    """oe-gateway, oe-stream and oe-marketdata take no argument but exactly --version or exactly --describe: anything
    else exits 64 (EX_USAGE) before a setting is read, naming the argument (an empty environment, so a started process
    would exit 78). Every binary of the package, oe-projector included, answers --describe with the line its package
    manifest is written from."""
    env = {"PATH": os.environ.get("PATH", "")}
    for name in ("oe-gateway", "oe-stream", "oe-marketdata"):
        binary = ctx.binary(name)
        done = subprocess.run([binary, "--version"], env=env, capture_output=True, text=True, timeout=10)
        check(done.returncode == 0 and done.stdout.startswith(name + " "), f"{name} --version: exit {done.returncode} "
              f"{done.stdout!r} {done.stderr!r}")
        for argv, named in ((["--foo"], "--foo"), (["--version", "extra"], "extra"), (["--version", "--version"], "--version"),
                            (["-v"], "-v"), (["version"], "version"), (["--VERSION"], "--VERSION"),
                            (["--version=1"], "--version=1"), ([""], ""), (["--rebuild"], "--rebuild"),
                            (["--describe", "x"], "--describe")):
            done = subprocess.run([binary] + argv, env=env, capture_output=True, text=True, timeout=10)
            check(done.returncode == 64 and f"argument '{named}' is not taken" in done.stderr and done.stdout == "",
                  f"{name} {argv}: exit {done.returncode}, expected 64 naming {named!r}: {done.stdout!r} {done.stderr!r}")
    for name, key in (("oe-gateway", "GATEWAY_DRIVER_MODE"), ("oe-stream", "STREAM_DRIVER_MODE"),
                      ("oe-marketdata", "MD_DRIVER_MODE"), ("oe-projector", "HISTORY_PROJECTOR_DRIVER_MODE")):
        done = subprocess.run([ctx.binary(name), "--describe"], env=env, capture_output=True, text=True, timeout=10)
        described = json.loads(done.stdout) if done.returncode == 0 else {}
        check(done.returncode == 0 and list(described) == ["settings", "provides", "requires"]
              and key in described["settings"] and isinstance(described["provides"], dict) and described["provides"]
              and isinstance(described["requires"], dict) and described["requires"],
              f"{name} --describe: exit {done.returncode} {done.stdout!r} {done.stderr!r}")


CASES = {"command_line": case_command_line}
for _role in ("gateway", "stream"):
    for _name, _fn in (("config_refused", case_config_refused), ("config_bad_values", case_config_bad_values),
                       ("config_postgres", case_config_postgres),
                       ("embedded_start_stop", case_embedded_start_stop),
                       ("embedded_idle_modes", case_embedded_idle_modes),
                       ("external_start_stop", case_external_start_stop),
                       ("external_without_driver", case_external_without_driver),
                       ("external_aeron_dir_missing", case_external_aeron_dir_missing),
                       ("external_driver_killed", case_external_driver_killed),
                       ("embedded_same_instance_refused", case_embedded_same_instance_refused),
                       ("admin_bind_in_use", case_admin_bind_in_use), ("duty_stall", case_duty_stall),
                       ("config_auth_files", case_config_auth_files)):
        CASES[f"{_role}.{_name}"] = (lambda fn, role: (lambda ctx: fn(ctx, role)))(_fn, _role)
CASES["stream.maintenance_notice"] = case_maintenance_notice
CASES["gateway.public_bind_in_use"] = lambda ctx: case_public_bind_in_use(ctx, "gateway")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--bin-dir", required=True)
    parser.add_argument("--work", required=True)
    parser.add_argument("cases", nargs="+")
    args = parser.parse_args()
    os.makedirs(args.work, exist_ok=True)
    failures = 0
    for name in args.cases:
        ctx = Ctx(args.bin_dir, args.work)
        try:
            if name == "footprint":
                footprint(ctx)
            elif name in CASES:
                CASES[name](ctx)
            else:
                raise Failure(f"unknown case {name} (known: {', '.join(sorted(CASES))}, footprint)")
            print(f"PASS {name}")
        except Failure as e:
            print(f"FAIL {name}: {e}")
            failures += 1
        finally:
            ctx.cleanup()
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
