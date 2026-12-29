#!/usr/bin/env python3
"""Check the pinned Core launch contract before running long T1 cases."""
from pathlib import Path
import re
import sys
import tempfile
import threading
from types import SimpleNamespace
import time
from urllib.request import urlopen

sys.path.insert(0, str(Path(__file__).resolve().parent))
import session_it
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "projector"))
import follow_it


def ready(base):
    roles = []
    for i in range(3):
        try:
            with urlopen(f"http://127.0.0.1:{session_it.node_port(base, i)}/health", timeout=1) as response:
                fields = dict(t.split("=", 1) for t in response.read().decode().split() if "=" in t)
                roles.append(fields.get("role", "").lower())
        except OSError:
            return False
    return sorted(roles) == ["follower", "follower", "leader"]


class Standstill:
    """The longest time this process was kept from running: a host that stands still for about a second makes the members
    lose each other, and they elect a leader again."""

    def __init__(self):
        self.longest = 0.0
        self.stopped = threading.Event()
        threading.Thread(target=self.watch, daemon=True).start()

    def watch(self):
        last = time.monotonic()
        while not self.stopped.wait(0.01):
            now = time.monotonic()
            self.longest = max(self.longest, now - last)
            last = now


def acknowledged(args, deadline):
    """Send the first configuration until the core answers it. A client that asked a leader just before another one is
    elected gets no answer, and a real client connects again. DUPLICATE is right only after an attempt without an answer:
    the core then took that one. A refusal is never repeated."""
    unanswered = 0
    while True:
        rc, reply = session_it.probe(args, "core-config", version=1, behavior=session_it.GENESIS_BEHAVIOR,
                                     genesis=7, wire=session_it.MONEY_WIRE, **session_it.MARKET)
        results = {row.get("result") for row in (reply or {}).get("replies", [])}
        if rc == 0 and ("ADOPTED" in results or (unanswered and "DUPLICATE" in results)):
            return unanswered
        if (reply or {}).get("outcome") != "UNKNOWN" or time.monotonic() >= deadline:
            raise RuntimeError(f"Core did not acknowledge the authenticated request, {unanswered + 1} attempts")
        unanswered += 1


def check(inputs, projector=False):
    args = SimpleNamespace(core_jar=str(inputs / "core-cluster.jar"), probe_jar=str(inputs / "CoreProbe.jar"),
                           port_base=27700 if projector else 26700, mode="embedded")
    with tempfile.TemporaryDirectory() as work:
        args.work = work
        args.core_driver = "embedded"
        cluster = follow_it.Cluster(args) if projector else session_it.Cluster(args, work)
        standstill = Standstill()
        try:
            cluster.start()
            deadline = time.monotonic() + 60
            while not ready(args.port_base):
                if any(p.poll() is not None for p in cluster.procs.values()) or time.monotonic() >= deadline:
                    raise RuntimeError("expected one leader and two followers")
                time.sleep(0.25)
            unanswered = acknowledged(args, deadline)
            print(f"Core acknowledged the authenticated request, {unanswered} attempts before it without an answer")
        except Exception:
            for log in Path(work).glob("core*.log"):
                print(log.name, log.read_text(errors="replace")[-2000:], file=sys.stderr)
            raise
        finally:
            standstill.stopped.set()
            lost = [f"{log.stem} {line}" for log in sorted(Path(work).glob("core*.log"))
                    for line in re.findall(r"^\S+Z .*(?:leader heartbeat timeout|inactive follower quorum).*$",
                                           log.read_text(errors="replace"), re.M)]
            print(f"longest standstill of this process {standstill.longest * 1000:.0f} ms, "
                  f"{len(lost)} times a member lost the others", *lost, sep="\n  ", flush=True)
            cluster.stop()


if __name__ == "__main__":
    inputs = Path(sys.argv[1]).resolve()
    check(inputs)
    check(inputs, projector=True)
