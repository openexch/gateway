#!/usr/bin/env python3
"""T1 row of a core that commits nothing for longer than its session timeout, through the real oe-gateway binary against
a real three-member core cluster (a heavy job, as session_it.py). The core closes the gateway's session, twice in a row,
while orders keep arriving; the exchange must come back by itself each time, with nothing restarted.

Every order has its own Idempotency-Key and its own quantity, and its client repeats the request with the same key after
every answer that leaves it open (504, 503, 429), until the order is taken.

Checks:
  tested    the core closed the session the gateway had before each stall with reason TIMEOUT (the core's own log), and no
            order was accepted for more than the session timeout, under one leader: a run without them did not test
            this, and fails
  gateway   the same process is connected, registered and ready again and takes orders, after each stall; no core member
            ended either
  answers   every request is answered within its deadline: 200, 201, 503 or 504. No other status
  refused   an order that was told as not taken (503) did not exist at the core then: judge_refusals
  once      the core holds exactly the orders the clients wanted, one per key, each under the orderId its client was told;
            a further request with the key of every order that met a 504, and of 50 others, answers that same order
  balances  per user: held funds = the holds = the open orders' price x quantity, and available + held = the deposit; the
            gateway's GET /balances says the same

usage: core_stall_it.py --bin-dir <build>/bin --core-jar <core-cluster.jar> --probe-jar <CoreProbe.jar>
                        --mode embedded|external --work <dir> [--port-base N]
       core_stall_it.py --self-test    (judge_refusals over planted answers, no cluster)
"""
import argparse
from collections import Counter
import contextlib
from concurrent.futures import ThreadPoolExecutor
import http.client
import io
import os
import re
import shutil
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
import uuid

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import log_relay  # noqa: E402
import rest_it  # noqa: E402  (the gateway process and its HTTP client)
import session_it  # noqa: E402  (the core cluster, the probe and the check helpers)

check = session_it.check
FP = session_it.FP
INSTANCE = 91
SESSION_TIMEOUT_S = 10    # the core's InfrastructureConstants.SESSION_TIMEOUT_NS
STALL_S = 20              # to fill the log window (about 6 s) and then the session timeout
DEADLINE_S = 5            # GATEWAY_REQUEST_TIMEOUT_MS
ANSWER_BOUND_S = DEADLINE_S + 3
BACK_BOUND_S = 60         # from the end of a stall to the first accepted order
RATE = 60                 # orders per second
REPEAT_S = 1
CLOCK_SLACK_S = 0.05      # the core stamps an order in its cluster time, the client its requests in this host's
USERS = list(range(1101, 1109))
DEPOSIT = 10**7
PRICE = 100
TAKEN = (200, 201)
OPEN_ANSWERS = (429, 503, 504)


class Order:
    """One order a client wants, and every answer it got: (sent, answered, status, body)."""

    def __init__(self, n):
        self.user = USERS[n % len(USERS)]
        self.key = str(uuid.uuid4())
        self.units = 10_000 + n  # the quantity in 1/10000
        self.answers = []

    def body(self):
        return {"marketId": "1", "side": "BUY", "type": "LIMIT", "timeInForce": "GTC", "price": str(PRICE),
                "quantity": f"{self.units // 10_000}.{self.units % 10_000:04d}"}

    def hold(self):
        return PRICE * self.units * (FP // 10_000)

    def send(self, port):
        sent = time.monotonic()
        try:
            status, body, _ = rest_it.http(port, "/api/v2/orders", "POST", self.body(), user=self.user, key=self.key)
        except (OSError, http.client.HTTPException) as e:  # refused, cut or no answer in 30 s
            status, body = 0, {"error": repr(e)}
        self.answers.append((sent, time.monotonic(), status, body or {}))
        return status

    def taken(self):
        return next((b for _, _, s, b in self.answers if s in TAKEN), None)


class Clients:
    """Starts RATE orders a second until stop(); each one is repeated until it is taken or the give-up time comes."""

    def __init__(self, port):
        self.port = port
        self.orders = []
        self.accepted = []  # the time of every accepted order
        self.stopping = threading.Event()
        self.give_up = float("inf")
        self.pool = ThreadPoolExecutor(1900)
        self.running = []
        self.thread = threading.Thread(target=self._start, daemon=True)
        self.thread.start()

    def _start(self):
        begun = time.monotonic()
        while not self.stopping.is_set():
            order = Order(len(self.orders))
            self.orders.append(order)
            self.running.append(self.pool.submit(self._client, order))
            time.sleep(max(0.0, begun + len(self.orders) / RATE - time.monotonic()))

    def _client(self, order):
        while True:
            status = order.send(self.port)
            if status in TAKEN:
                self.accepted.append(order.answers[-1][1])
                return
            if status not in OPEN_ANSWERS or time.monotonic() > self.give_up:
                return
            time.sleep(REPEAT_S)

    def accepted_after(self, since, timeout):
        """The time of the first order that was sent after `since` and accepted, None when none came."""
        end = time.monotonic() + timeout
        while time.monotonic() < end:
            times = [a[1] for o in list(self.orders) for a in list(o.answers) if a[2] in TAKEN and a[0] > since]
            if times:
                return min(times)
            time.sleep(0.05)
        return None

    def stop(self, timeout):
        self.stopping.set()
        self.thread.join()
        self.give_up = time.monotonic() + timeout
        for f in self.running:
            f.result()


class Cluster(session_it.Cluster):
    """The core with a relay between its members."""
    # the leader stops when its publication window (half a term) and the follower's receiver window are full
    ENV = {"TRANSPORT_LOG_TERM_LENGTH": "256k", "TRANSPORT_LOG_RCV_WINDOW": "64k"}

    def start(self):
        self.relay = subprocess.Popen(
            [sys.executable, "-I", log_relay.__file__, str(self.args.port_base), str(session_it.PORT_STRIDE)],
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
        if self.relay.stdout.readline() != "ready\n":
            raise RuntimeError("the relay between the members did not start")
        super().start()

    def addresses(self, i):
        return ["localhost" if j == i else log_relay.relay_host(j) for j in range(3)]

    def tell_relay(self, command):
        self.relay.stdin.write(command + "\n")
        self.relay.stdin.flush()
        return self.relay.stdout.readline().strip()

    def stall(self, member, seconds):
        """Keeps the log from the member; returns the number of frames it lost."""
        self.tell_relay(f"hold {member}")
        time.sleep(seconds)
        return int(self.tell_relay("pass"))

    def stop(self):
        super().stop()
        self.relay.kill()
        self.relay.wait()


def judge_refusals(orders, created):
    """No order that was told as not taken existed at the core then. `created` is when the core made an order, by user and
    quantity (time.monotonic of this process). The number allowed is 0. A repeat that answers `duplicate` proves nothing:
    the gateway may have offered that repeat itself twice. So the core's own creation time decides: an order told as not
    taken may exist only from the client's next request on. A 503 after a 504 is judged only when the core itself refused
    (it has a reason): one of the gateway's own says nothing about the attempt that ended 504."""
    judged, not_judged, wrong = 0, 0, []
    for o in orders:
        maybe_applied = False
        for n, (_, _, status, body) in enumerate(o.answers):
            if status in TAKEN:
                break
            if status in (0, 504):
                maybe_applied = True
            if status != 503:
                continue
            maybe_applied = maybe_applied and not body.get("reason")
            if maybe_applied:
                not_judged += 1
                continue
            judged += 1
            next_sent = o.answers[n + 1][0] if n + 1 < len(o.answers) else float("inf")
            made = created.get((o.user, o.units))
            if made is not None and made < next_sent - CLOCK_SLACK_S:
                wrong.append((made, o.answers))
                break
    if judged == 0:
        print(f"no refusal seen that says something about an order ({not_judged} came after a 504): not checked whether an "
              "order told as not taken was taken", flush=True)
        return
    check(not wrong, f"none of the {judged} times an order was told as not taken did it exist at the core",
          f"{len(wrong)}: {wrong[:1]}")


def self_test():
    """judge_refusals must be red for a planted false refusal, green for a true one, and claim nothing without one."""
    own, core, taken, twice = {"code": "CORE_UNAVAILABLE"}, {"code": "NO_MATCHING", "reason": "NO_MATCHING"}, {}, {
        "duplicate": True}
    cases = [  # name, answers (sent, answered, status, body), when the core made the order, verdict
        ("refused, then taken", [(0, 1, 503, core), (2, 3, 201, taken)], 2.5, "PASS"),
        ("refused, then taken by a repeat that was offered twice", [(0, 1, 503, own), (2, 3, 200, twice)], 2.5, "PASS"),
        ("refused and never made", [(0, 1, 503, core)], None, "PASS"),
        ("refused although it was taken", [(0, 1, 503, own), (2, 3, 200, twice)], 0.5, "FAIL"),
        ("refused, made late, before the repeat", [(0, 1, 503, core), (2, 3, 200, twice)], 1.5, "FAIL"),
        ("refused although it was taken, never repeated", [(0, 1, 503, core)], 0.5, "FAIL"),
        ("the core refused what a 504 had taken", [(0, 1, 504, {}), (2, 3, 503, core), (4, 5, 200, twice)], 0.5, "FAIL"),
        ("never offered after a 504 that was taken", [(0, 1, 504, {}), (2, 3, 503, own), (4, 5, 200, twice)], 0.5, "no refusal"),
        ("no refusal", [(0, 1, 504, {}), (2, 3, 200, twice)], 0.5, "no refusal"),
    ]
    bad = 0
    for n, (name, answers, made, want) in enumerate(cases):
        order = Order(n)
        order.answers = answers
        said = io.StringIO()
        before = len(session_it.FAILED)
        with contextlib.redirect_stdout(said):
            judge_refusals([order], {} if made is None else {(order.user, order.units): made})
        ok = said.getvalue().startswith(want) and (len(session_it.FAILED) > before) == (want == "FAIL")
        bad += not ok
        print(f"{'ok' if ok else 'WRONG'}: {name}: {said.getvalue().strip()[:120]}")
    print(f"CORE STALL JUDGE {'FAIL' if bad else 'PASS'}: {len(cases)} cases, {bad} wrong")
    return 1 if bad else 0


def core_log(cluster, member):
    with open(os.path.join(cluster.work, f"core{member}.log")) as f:
        return f.read()


def gateway_session(cluster, member):
    """The id of the gateway's newest registered session, as the core member logged it."""
    ids = re.findall(rf"SESSION REGISTERED: session=(\d+) class=GATEWAY identity={INSTANCE}\b", core_log(cluster, member))
    return int(ids[-1]) if ids else None


def close_line(cluster, member, session):
    found = re.search(rf"^.*SESSION CLOSE: session={session} class=GATEWAY .*$", core_log(cluster, member), re.M)
    return found.group(0) if found else None


def leader_of(args):
    for i in range(3):
        try:
            url = f"http://127.0.0.1:{session_it.node_port(args.port_base, i)}/health"
            with urllib.request.urlopen(url, timeout=5) as r:
                text = r.read().decode()
        except urllib.error.HTTPError as e:
            text = e.read().decode()
        except OSError:
            continue
        if re.search(r"\brole=LEADER\b", text):
            return i
    return None


def metric(gw, name):
    found = re.search(rf"^gateway_{name} (\d+)", gw.admin_get("/metrics")[1], re.M)
    return int(found.group(1)) if found else None


def main():
    if sys.argv[1:] == ["--self-test"]:
        return self_test()
    ap = argparse.ArgumentParser()
    ap.add_argument("--bin-dir", required=True)
    ap.add_argument("--core-jar", required=True)
    ap.add_argument("--probe-jar", required=True)
    ap.add_argument("--work", required=True)
    ap.add_argument("--port-base", type=int, default=9800)
    ap.add_argument("--mode", choices=["embedded", "external"], default="embedded")
    args = ap.parse_args()
    shutil.rmtree(args.work, ignore_errors=True)
    os.makedirs(args.work)
    print(f"core_stall_it mode={args.mode} work={args.work} ports={args.port_base}", flush=True)
    cluster = Cluster(args, args.work)
    driver = None
    gateways = []
    try:
        os.makedirs(cluster.shm, exist_ok=True)
        args.driver_parent = os.path.join(cluster.shm, "gw")
        os.makedirs(args.driver_parent, exist_ok=True)
        if args.mode == "external":
            args.driver_dir = os.path.join(cluster.shm, "external-driver")
            dlog = open(os.path.join(args.work, "driver.log"), "w")
            driver = subprocess.Popen([os.path.join(args.bin_dir, "gw_test_media_driver"), args.driver_dir],
                                      stdout=dlog, stderr=subprocess.STDOUT)
            for _ in range(100):
                if os.path.exists(os.path.join(args.driver_dir, "cnc.dat")):
                    break
                time.sleep(0.1)
        cluster.start()
        run(args, cluster, gateways)
    finally:
        for gw in gateways:
            gw.stop()
        cluster.stop()
        if driver is not None:
            driver.terminate()
            try:
                driver.wait(timeout=10)
            except subprocess.TimeoutExpired:
                driver.kill()
    failed = session_it.FAILED
    print(f"CORE STALL IT {'FAIL' if failed else 'PASS'} {args.mode} {' '.join(failed)}".rstrip(), flush=True)
    return 0 if not failed else 1


def open_exchange(args, cluster, gw):
    """Configures the core, connects the stand-in for matching, opens the gate and funds the users."""
    if not check(gw.wait_ready("/ready/session", 120), "the gateway registered with the core"):
        return False
    rcs = [session_it.probe(args, "core-config", version=v, behavior=session_it.GENESIS_BEHAVIOR, genesis=7,
                            wire=session_it.MONEY_WIRE, **session_it.MARKET)[0] for v in (1, 2)]
    rcs.append(session_it.probe(args, "risk", version=1, market=1, min_qty=1, max_qty=10**6 * FP, collar_bps=5000,
                                per_sec=1000, max_open=5000, slippage_bps=100)[0])
    limits = session_it.core_limits(args)
    ingress = f"0=localhost:{args.port_base + 2},1=localhost:{args.port_base + 102},2=localhost:{args.port_base + 202}"
    driver_dir = args.driver_dir if args.mode == "external" else args.driver_parent
    cluster.matching = session_it.Matching(args, driver_dir, ingress, args.work)
    bound = cluster.matching.bind(7)
    rcs.append(session_it.probe(args, "gate", market=0, state="OPEN", reason="ADMIN")[0])
    rcs += [session_it.probe(args, "deposit", user=u, asset=0, amount=DEPOSIT * FP, rh=9, rl=u)[0] for u in USERS]
    check(limits and bound and not any(rcs), f"core configured, gate open, {len(USERS)} users funded", str(rcs))
    return check(gw.wait_ready("/ready", 30), "the gateway is ready")


def run(args, cluster, gateways):
    gw = rest_it.Gateway(args, None, "gateway", INSTANCE, {"GATEWAY_PRINCIPAL_RATE": "100000/s",
                                                          "GATEWAY_PRINCIPAL_BURST": "100000"})
    gateways.append(gw)
    if not open_exchange(args, cluster, gw):
        return
    leader = leader_of(args)
    if not check(leader is not None, "the core has a leader"):
        return
    away, stalled = [i for i in range(3) if i != leader]
    cluster.procs[away].kill()
    cluster.procs[away].wait()
    print(f"leader {leader}; follower {away} is away; follower {stalled} will lose the log", flush=True)

    clients = Clients(gw.public)
    stalls = []  # (session before it, begin, end, first order accepted after it)
    if not check(clients.accepted_after(time.monotonic(), 10) is not None, "orders are taken with one follower away"):
        clients.stop(0)
        return
    time.sleep(3)
    for n in (1, 2):
        session = gateway_session(cluster, leader)
        begin = time.monotonic()
        lost = cluster.stall(stalled, STALL_S)
        end = time.monotonic()
        back = clients.accepted_after(end, BACK_BOUND_S)
        if not check(back is not None, f"stall {n}: orders are taken again without any action"):
            print("status", rest_it.http(gw.public, "/api/v2/status")[2], flush=True)
            print("an operator's pass of the start check:", cluster.matching.operator_passes(), flush=True)
            back = clients.accepted_after(end, 30)
        stalls.append((session, begin, end, back))
        first = "never" if back is None else f"{back - end:.1f} s after it"
        print(f"stall {n}: gateway session {session}, no log for {end - begin:.1f} s ({lost} frames lost), "
              f"first order {first}", flush=True)
        if back is None:
            break
    time.sleep(3)
    clients.stop(30)

    # ---- the stall was the one meant: the core's session timeout ran out, and the core says so itself
    for n, (session, begin, end, back) in enumerate(stalls, 1):
        line = None
        until = time.monotonic() + SESSION_TIMEOUT_S + 10
        while line is None and time.monotonic() < until:
            line = close_line(cluster, leader, session)
            time.sleep(0.2)
        check(line is not None and line.endswith("reason=TIMEOUT"),
              f"stall {n}: the core closed the gateway's session {session} with TIMEOUT", f"did not test it: {line}")
        print(f"core member {leader}: {line}", flush=True)
        times = sorted(t for t in clients.accepted if t <= (back or end))
        quiet = max((b - a for a, b in zip(times, times[1:]) if b > begin), default=0.0)
        check(quiet > SESSION_TIMEOUT_S,
              f"stall {n}: no order accepted for {quiet:.1f} s, more than the core's session timeout", "did not test it")
    check(len(stalls) == 2, "both stalls ran")
    check(leader_of(args) == leader and "inactive follower quorum" not in core_log(cluster, leader),
          "the leader stayed in office", "did not test it")

    # ---- the gateway
    ended = {i: p.poll() for i, p in cluster.procs.items() if i != away and p.poll() is not None}
    check(not ended, "no core member ended", str(ended))
    check(gw.p.poll() is None and gw.wait_ready("/ready", 10), "the same gateway process is ready", str(gw.p.poll()))
    print("gateway metrics:", {k: metric(gw, k) for k in (
        "session_registrations_total", "reoffers_total", "outcome_unknown_total", "late_replies_total")}, flush=True)
    rest_it.no_refused(gw, "gateway")

    # ---- the answers
    orders = clients.orders
    answers = [(o, a) for o in orders for a in o.answers]
    codes = Counter(f"{a[2]} {a[3].get('code', '')}".strip() for _, a in answers)
    print(f"{len(orders)} orders wanted, {len(answers)} requests: {dict(sorted(codes.items()))}", flush=True)
    for n, (_, begin, end, back) in enumerate(stalls, 1):
        during = Counter(a[2] for _, a in answers if begin - DEADLINE_S < a[0] < (back or end) and a[1] > begin)
        print(f"stall {n}: answers of the requests in flight or sent in it: {dict(sorted(during.items()))}", flush=True)
        check(during[504] > 0, f"stall {n}: requests were in flight", "did not test it")
    longest = max(a[1] - a[0] for _, a in answers)
    check(longest < ANSWER_BOUND_S, f"every request is answered, the slowest after {longest:.2f} s")
    wrong = [(a[2], a[3]) for _, a in answers if a[2] not in TAKEN + (503, 504)]
    check(not wrong, "no answer but 200, 201, 503 and 504", f"{len(wrong)}: {wrong[:3]}")
    late = sum(1 for o in orders if any(a[2] in (0, 504) for a in o.answers) and (o.taken() or {}).get("duplicate"))
    print(f"{late} orders met a 504 and the repeat answered duplicate", flush=True)
    open_orders = [o for o in orders if o.taken() is None]
    check(not open_orders, "every client got its order", f"{len(open_orders)}: {[o.answers[-1] for o in open_orders[:2]]}")

    # ---- once: a repeat answers the first decision, and the core holds one order per key
    unsure = [o for o in orders if any(a[2] == 504 for a in o.answers)]
    others = [o for o in orders if o not in unsure][:50]
    again = [o for o in unsure + others if o.taken()]
    with ThreadPoolExecutor(16) as pool:
        list(pool.map(lambda o: o.send(gw.public), again))
    bad = [o.answers for o in again if o.answers[-1][2] != 200 or not o.answers[-1][3].get("duplicate")
           or o.answers[-1][3].get("orderId") != o.taken()["orderId"]]
    check(again and not bad, f"a repeat of {len(again)} taken orders ({len(unsure)} met a 504) answers the first decision",
          f"{len(bad)}: {bad[:1]}")
    _, dump = session_it.probe(args, "order-dump")
    _, events = session_it.probe(args, "order-events", fields="full", **{"from": 0})
    _, money = session_it.probe(args, "money-dump")
    held = {x["order"]: x for x in (dump or {}).get("orders", [])}
    wanted = {int(o.taken()["orderId"]): o for o in orders if o.taken()}
    twice = [q for q, n in Counter(x["quantity"] for x in held.values()).items() if n > 1]
    check(len(wanted) == len(orders) and set(held) == set(wanted) and not twice and all(
        held[i]["user"] == o.user and held[i]["quantity"] == o.units * (FP // 10_000) for i, o in wanted.items()),
        f"the core holds exactly the {len(orders)} orders that were wanted",
        f"{len(held)} held, {len(wanted)} told, not told {sorted(set(held) - set(wanted))[:5]}, "
        f"not held {sorted(set(wanted) - set(held))[:5]}, twice {twice[:5]}")

    # ---- the refusals, by the time the core made each order
    offset = time.time() - time.monotonic()
    created = {(e["user"], e["quantity"] // (FP // 10_000)): e["created_us"] / 1e6 - offset
               for e in (events or {}).get("events", [])}
    early = [o.answers for o in orders if created.get((o.user, o.units), float("inf")) < o.answers[0][0] - CLOCK_SLACK_S]
    if check(all((o.user, o.units) in created for o in wanted.values()) and not early,
             "the core's events give every order's creation time, none before its first request", str(early[:1])):
        judge_refusals(orders, created)

    # ---- balances
    wrong = []
    for user in USERS:
        need = sum(o.hold() for o in orders if o.user == user)
        row = next((b for b in (money or {}).get("balances", []) if b["user"] == user and b["asset"] == 0), {})
        holds = sum(h["remaining"] for h in (money or {}).get("holds", []) if h["user"] == user)
        in_orders = sum(x["hold_amount"] for x in held.values() if x["user"] == user)
        _, body, _ = rest_it.http(gw.public, "/api/v2/balances", user=user)
        told = next((r["locked"] for r in (body or {}).get("assets", []) if r["assetId"] == "0"), None)
        if not (row.get("locked") == holds == in_orders == need and row["available"] + need == DEPOSIT * FP
                and told is not None and round(float(told) * FP) == need):
            wrong.append((user, need, row, holds, in_orders, told))
    check(not wrong, f"the balances of {len(USERS)} users agree: held funds = open orders, the rest is available",
          str(wrong[:2]))


if __name__ == "__main__":
    sys.exit(main())
