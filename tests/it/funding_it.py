#!/usr/bin/env python3
"""T1 row of the registration deposit through the real oe-gateway: a three-member core cluster (as session_it.py), a
throwaway PostgreSQL container (the users database) and the treasury lane. A heavy job: run it under the lock.

The gateway stops between a made-up deposit and its answer:
  1. an account is registered while the core has no limits record: the deposit is refused for now and noted as open
  2. the members are stopped (SIGSTOP), the user logs in: the deposit goes out and nobody answers
  3. the gateway is killed (SIGKILL) and the members go on: the core books the deposit
  4. after the time the core remembers a request (60 s here) a new gateway starts and the user logs in: nothing is sent,
     the balance is one deposit, and the metric counts one whose end is not known
Control, at the end: the same row with the deposit noted as open again. It must be booked a second time; otherwise step 4
proves nothing, because the core still knew the request.

usage: funding_it.py --bin-dir <build>/bin --core-jar <core-cluster.jar> --probe-jar <CoreProbe.jar>
                     --image <postgres@sha256:...> --work <dir> [--port-base N]
"""
import argparse
import os
import secrets
import shutil
import signal
import subprocess
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import rest_it  # noqa: E402  (the gateway process and the treasury key the core is started with)
import session_it  # noqa: E402

check = session_it.check
CAP = 1000 * session_it.FP
MONEY_TTL_MS = 60_000  # the shortest the core takes
ALICE = {"username": "alice", "password": "secret-1"}


def docker(*args, check=True):
    return subprocess.run(["docker", *args], check=check, capture_output=True, text=True)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--bin-dir", required=True)
    ap.add_argument("--core-jar", required=True)
    ap.add_argument("--probe-jar", required=True)
    ap.add_argument("--image", required=True)
    ap.add_argument("--work", required=True)
    ap.add_argument("--port-base", type=int, default=9800)
    ap.add_argument("--mode", choices=["embedded"], default="embedded")
    args = ap.parse_args()
    shutil.rmtree(args.work, ignore_errors=True)
    os.makedirs(args.work)
    base = args.port_base
    ingress = f"0=localhost:{base + 2},1=localhost:{base + 102},2=localhost:{base + 202}"
    pg = f"gw-funding-it-{os.getpid()}-{secrets.token_hex(3)}"
    password = secrets.token_hex(16)
    cluster = session_it.Cluster(args, args.work)
    gateways = []

    def sql(statement):
        return docker("exec", pg, "psql", "-U", "gw", "-d", "gw", "-At", "-c", statement).stdout.strip()

    def gateway(name, instance):
        g = rest_it.Gateway(args, None, name, instance, {
            "GATEWAY_AUTH_MODES": "demo", "GATEWAY_PBKDF2_ITERATIONS": "20000",
            "GATEWAY_PG_URL": f"postgresql://gw:{password}@127.0.0.1:{pg_port}/gw",
            "GATEWAY_TREASURY_CREDENTIAL": rest_it.TREASURY_KEY, "GATEWAY_ALLOW_TREASURY_LANE": "1",
            "GATEWAY_FAUCET_MAX_AMOUNT": "0:1000"})
        gateways.append(g)
        check(g.wait_ready("/ready/session", 120), f"{name} registered with the core")
        end = time.time() + 60
        while time.time() < end and '"treasuryLane":"on"' not in g.admin_get("/health")[1]:
            time.sleep(0.2)
        while time.time() < end and "users store: schema ready" not in open(g.log.name).read():
            time.sleep(0.2)
        time.sleep(2)  # the treasury session registers on its own
        return g

    def metric(g, name):
        for line in g.admin_get("/metrics")[1].splitlines():
            if line.startswith(f"gateway_{name} "):
                return int(line.split()[1])
        return None

    def balance(user):
        _, dump = session_it.probe(args, "money-dump")
        return [b for b in (dump or {}).get("balances", []) if b.get("user") == user]

    def available(user):
        rows = balance(user)
        return int(rows[0]["available"]) if rows else 0

    def wait_for(what, timeout=30):
        end = time.time() + timeout
        while time.time() < end:
            if what():
                return True
            time.sleep(0.2)
        return False

    def members(sig):
        for pid in cluster.pids.values():
            os.kill(pid, sig)

    try:
        docker("run", "-d", "--rm", "--name", pg, "--memory", "2g", "-e", "POSTGRES_USER=gw", "-e",
               f"POSTGRES_PASSWORD={password}", "-e", "POSTGRES_DB=gw", "-p", "127.0.0.1::5432", args.image)
        check(wait_for(lambda: docker("exec", pg, "pg_isready", "-U", "gw", "-d", "gw", "-h", "127.0.0.1",
                                      check=False).returncode == 0, 60), "the users database is up")
        pg_port = docker("port", pg, "5432/tcp").stdout.strip().splitlines()[0].rsplit(":", 1)[1]
        os.makedirs(cluster.shm, exist_ok=True)
        args.driver_parent = os.path.join(cluster.shm, "gw")
        os.makedirs(args.driver_parent, exist_ok=True)
        cluster.start()

        # ---- 1: refused for now
        a = gateway("gateway-a", 81)
        rc, _ = session_it.probe(args, "core-config", version=1, behavior=session_it.GENESIS_BEHAVIOR, genesis=7,
                                 wire=session_it.MONEY_WIRE, **session_it.MARKET)
        check(rc == 0, "the core has its config and no limits")
        time.sleep(1)
        status, body, raw = rest_it.http(a.public, "/api/v2/auth/register", "POST", ALICE)
        if not check(status == 201 and body["funded"] is False, "registered without a deposit", f"{status} {raw}"):
            return 1
        user = int(body["userId"])
        # between two tries the row says "open"; stop there
        check(wait_for(lambda: sql(f"SELECT open_funding FROM users WHERE user_id = {user}") == "{0}"),
              "the refused deposit is noted as open")
        a.p.kill()
        a.p.wait()
        if sql(f"SELECT open_funding FROM users WHERE user_id = {user}") != "{0}":
            check(False, "the gateway was stopped inside a try: run again")
            return 1
        rc, _ = session_it.probe(args, "core-limits", version=1, order_ttl_ms=900_000, money_ttl_ms=MONEY_TTL_MS,
                                 ring=65_536, requests=1_000_000, users=200_000, open_orders=200_000)
        cluster.matching = session_it.Matching(args, args.driver_parent, ingress, args.work)
        check(rc == 0 and cluster.matching.bind(7), "the core has its limits and its matching side")
        rc, _ = session_it.probe(args, "gate", market=0, state="OPEN", reason="ADMIN")
        rc2, _ = session_it.probe(args, "deposit", user=4242, asset=0, amount=1, rh=9, rl=2)
        check(rc == 0 and rc2 == 0 and available(user) == 0, "the core takes deposits, and alice has none")

        # ---- 2 and 3: sent, no answer, killed
        b = gateway("gateway-b", 82)
        check(metric(b, "register_funding_unknown") == 0, "no deposit with an unknown end yet")
        members(signal.SIGSTOP)
        try:
            status, _, raw = rest_it.http(b.public, "/api/v2/auth/login", "POST", ALICE)
            check(status == 200, "login while the core stands still", f"{status} {raw}")
            check(wait_for(lambda: metric(b, "register_funding_deposits_total") == 1, 5), "the deposit went out")
            time.sleep(0.3)
            noted = sql(f"SELECT open_funding, sent_funding FROM users WHERE user_id = {user}")
            b.p.kill()
            b.p.wait()
        finally:
            members(signal.SIGCONT)
        check(noted == "{}|{0}", "noted as sent before the answer", noted)
        if not check(wait_for(lambda: available(user) == CAP), "the core booked it after the gateway was gone",
                     str(balance(user))):
            return 1

        # ---- 4: the core has forgotten the request
        time.sleep(MONEY_TTL_MS / 1000 + 10)
        c = gateway("gateway-c", 83)
        status, _, raw = rest_it.http(c.public, "/api/v2/auth/login", "POST", ALICE)
        check(status == 200, "login after the core has forgotten the request", f"{status} {raw}")
        time.sleep(3)
        check(metric(c, "register_funding_deposits_total") == 0, "nothing was sent again")
        check(available(user) == CAP, "one deposit", str(balance(user)))
        check(metric(c, "register_funding_unknown") == 1, "one deposit with an unknown end is counted")

        # ---- control
        sql(f"UPDATE users SET open_funding = sent_funding, sent_funding = '{{}}' WHERE user_id = {user}")
        status, _, raw = rest_it.http(c.public, "/api/v2/auth/login", "POST", ALICE)
        check(status == 200 and wait_for(lambda: available(user) == 2 * CAP),
              "control: noted as open it is booked a second time", str(balance(user)))
        rest_it.no_refused(c, "gateway-c")
    finally:
        for g in gateways:
            if g.p.poll() is None:
                g.stop()
        cluster.stop()
        docker("rm", "-f", pg, check=False)
    print("FUNDING IT " + ("PASS" if not session_it.FAILED else "FAIL " + " ".join(session_it.FAILED)), flush=True)
    return 0 if not session_it.FAILED else 1


if __name__ == "__main__":
    sys.exit(main())
