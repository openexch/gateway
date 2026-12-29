#!/usr/bin/env python3
"""Splits the T1 cases of a configured build into shards that CI runs on separate hosts, and checks a shard's run.

Every T1 case is RUN_SERIAL (three core members and the gateway processes take the host), so the cases are not run
side by side on one host: each shard runs its list in sequence on its own runner.

  t1_shards.py plan --build <dir> --shards <n> --costs <file> --out <dir>
      Lists the cases with the label t1 (ctest -N), refuses a build that registers none, and assigns them to n shards,
      longest first to the least loaded shard, by the seconds in the costs file (a case the file does not name counts
      as the median). Writes <out>/shard-<k>.txt (k = 1..n, one name per line) and refuses a plan with an empty shard
      or one that does not hold every case exactly once. Refuses a build that lacks a case the costs file names (a jar
      or an option was missing when it was configured), and one with an it.* case that has no label t1.
  t1_shards.py check --plan <shard-k.txt> --junit <file>
      Refuses a run whose JUnit report does not name exactly the cases of the plan.

The costs file holds "<case> <seconds>" lines ('#' starts a comment). A stale value only makes a shard longer. A case
that is removed or renamed must be removed or renamed there too.
"""
import argparse
import json
import pathlib
import statistics
import subprocess
import sys
import xml.etree.ElementTree as ET


def listed(build, *select):
    out = subprocess.run(["ctest", "--test-dir", str(build), "-N", *select, "--show-only=json-v1"],
                         check=True, capture_output=True, text=True).stdout
    return [t["name"] for t in json.loads(out).get("tests", [])]


def registered(build):
    names = listed(build, "-L", "t1")
    if not names:
        sys.exit(f"t1_shards: refused: {build} registers no test with the label t1 (the core and probe jars missing?)")
    if len(set(names)) != len(names):
        sys.exit("t1_shards: refused: a T1 case name is registered twice")
    unlabelled = sorted(n for n in listed(build) if n.startswith("it.") and n not in set(names))
    if unlabelled:
        sys.exit(f"t1_shards: refused: no label t1, so no shard would run: {unlabelled}")
    return names


def read_costs(path):
    costs = {}
    for number, line in enumerate(pathlib.Path(path).read_text().splitlines(), 1):
        line = line.split("#", 1)[0].strip()
        if not line:
            continue
        parts = line.split()
        if len(parts) != 2:
            sys.exit(f"t1_shards: refused: {path}:{number}: expected '<case> <seconds>', got '{line}'")
        costs[parts[0]] = float(parts[1])
    return costs


def plan(args):
    names = registered(args.build)
    costs = read_costs(args.costs)
    gone = sorted(set(costs) - set(names))
    if gone:
        sys.exit(f"t1_shards: refused: {args.costs} names {len(gone)} cases this build does not register (a jar or an "
                 f"option missing at the configure, or a case that was removed): {gone}")
    default = statistics.median(costs.values()) if costs else 1.0
    weight = {n: costs.get(n, default) for n in names}
    if args.shards < 1 or args.shards > len(names):
        sys.exit(f"t1_shards: refused: {args.shards} shards for {len(names)} cases")
    shards = [[] for _ in range(args.shards)]
    load = [0.0] * args.shards
    for name in sorted(names, key=lambda n: (-weight[n], n)):
        k = load.index(min(load))
        shards[k].append(name)
        load[k] += weight[name]
    flat = [n for s in shards for n in s]
    if sorted(flat) != sorted(names) or any(not s for s in shards):
        sys.exit("t1_shards: refused: the plan does not hold every T1 case exactly once in non-empty shards")
    out = pathlib.Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    unknown = [n for n in names if n not in costs]
    print(f"{len(names)} T1 cases in {args.shards} shards ({len(unknown)} without a cost, counted as {default:.0f} s)")
    for k, cases in enumerate(shards, 1):
        (out / f"shard-{k}.txt").write_text("".join(n + "\n" for n in cases))
        print(f"shard {k}: {len(cases)} cases, about {load[k - 1]:.0f} s")
    for n in unknown:
        print(f"no cost for {n}")


def check(args):
    planned = [n for n in pathlib.Path(args.plan).read_text().split() if n]
    if not planned:
        sys.exit(f"t1_shards: refused: {args.plan} is empty")
    ran = [tc.get("name") for tc in ET.parse(args.junit).getroot().iter("testcase")]
    missing = sorted(set(planned) - set(ran))
    extra = sorted(set(ran) - set(planned))
    if missing or extra or len(ran) != len(planned):
        sys.exit(f"t1_shards: refused: the run differs from the plan: missing {missing}, not planned {extra}, "
                 f"{len(ran)} run for {len(planned)} planned")
    print(f"{len(ran)} of {len(planned)} planned T1 cases ran")


def main():
    ap = argparse.ArgumentParser()
    sub = ap.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("plan")
    p.add_argument("--build", required=True)
    p.add_argument("--shards", required=True, type=int)
    p.add_argument("--costs", required=True)
    p.add_argument("--out", required=True)
    c = sub.add_parser("check")
    c.add_argument("--plan", required=True)
    c.add_argument("--junit", required=True)
    args = ap.parse_args()
    plan(args) if args.cmd == "plan" else check(args)


if __name__ == "__main__":
    main()
