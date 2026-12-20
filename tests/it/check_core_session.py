#!/usr/bin/env python3
"""Check the pinned Core launch contract before running long T1 cases."""
from pathlib import Path
import sys
import tempfile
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


def check(inputs, projector=False):
    args = SimpleNamespace(core_jar=str(inputs / "core-cluster.jar"), probe_jar=str(inputs / "CoreProbe.jar"),
                           port_base=27700 if projector else 26700, mode="embedded")
    with tempfile.TemporaryDirectory() as work:
        args.work = work
        args.core_driver = "embedded"
        cluster = follow_it.Cluster(args) if projector else session_it.Cluster(args, work)
        try:
            cluster.start()
            deadline = time.monotonic() + 60
            while not ready(args.port_base):
                if any(p.poll() is not None for p in cluster.procs.values()) or time.monotonic() >= deadline:
                    raise RuntimeError("expected one leader and two followers")
                time.sleep(0.25)
            rc, reply = session_it.probe(args, "core-config", version=1, behavior=session_it.GENESIS_BEHAVIOR,
                                         genesis=7, tick=1, min=1, max=10**15, lot=1, wire=session_it.MONEY_WIRE)
            if rc or not reply or not any(row.get("result") == "ADOPTED" for row in reply.get("replies", [])):
                raise RuntimeError("Core did not acknowledge the authenticated request")
        except Exception:
            for log in Path(work).glob("core*.log"):
                print(log.name, log.read_text(errors="replace")[-2000:], file=sys.stderr)
            raise
        finally:
            cluster.stop()


if __name__ == "__main__":
    inputs = Path(sys.argv[1]).resolve()
    check(inputs)
    check(inputs, projector=True)
