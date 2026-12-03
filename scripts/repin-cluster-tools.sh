#!/bin/bash
# Re-pins cluster-tools: one command; it changes dependencies.lock and, when the money schema commit moves, the T1 core
# jar pin of tests/it/t1-inputs.lock.
#
#   scripts/repin-cluster-tools.sh <40-hex cluster-tools commit sha>
#
# Downloads the source tarball of that commit, computes its sha256, reads the money schema pin from the tree's own
# dependencies.lock, downloads that schema at its commit, checks its sha256 against the tree's lock and reads its
# version, then rewrites the cluster_tools_* and money_schema_* entries of this repository's lock. Nothing is taken
# from a branch tip: the argument is a full commit sha. Run scripts/fetch-cluster-tools.sh afterwards (CI does) to
# verify the new pin end to end; review the diff it prints before committing.
#
# The T1 core jar (core-cluster.jar built at money_schema_ref) is pinned by that ref and the jar's sha256. When the
# money schema commit moves, core_jar_ref follows it and core_jar_sha256 is emptied: the sha256 is the built jar's, so
# it is never guessed here. The script prints the two ways to pin it (a local core build, or the sha256 the CI t1-build
# job prints for the empty pin before it fails).
set -euo pipefail

[ $# -eq 1 ] || { echo "usage: $0 <40-hex cluster-tools commit sha>" >&2; exit 64; }
REF=$1
[[ "$REF" =~ ^[0-9a-f]{40}$ ]] || { echo "FATAL: give the full 40-hex commit sha, got '$REF'" >&2; exit 64; }

HERE=$(cd "$(dirname "$0")/.." && pwd)
LOCK=${GW_LOCK:-$HERE/dependencies.lock}
T1_LOCK=${GW_T1_LOCK:-$HERE/tests/it/t1-inputs.lock}
WORK=$(mktemp -d)
trap 'rm -rf "$WORK"' EXIT

REPO=$(python3 -I -c 'import json,sys; print(json.load(open(sys.argv[1]))["cluster_tools_repo"])' "$LOCK")
URL="https://codeload.github.com/$REPO/tar.gz/$REF"
curl -sfL --retry 3 "$URL" -o "$WORK/ct.tar.gz"
TARBALL_SHA=$(sha256sum "$WORK/ct.tar.gz" | cut -d' ' -f1)
mkdir "$WORK/x"
tar -xzf "$WORK/ct.tar.gz" -C "$WORK/x" --no-same-owner "cluster-tools-$REF/dependencies.lock"
CT_LOCK="$WORK/x/cluster-tools-$REF/dependencies.lock"

read_ct() { python3 -I -c 'import json,sys; print(json.load(open(sys.argv[1]))[sys.argv[2]])' "$CT_LOCK" "$1"; }
MONEY_REPO=$(read_ct money_schema_repo)
MONEY_REF=$(read_ct money_schema_ref)
MONEY_PATH=$(read_ct money_schema_path)
MONEY_SHA=$(read_ct money_schema_sha256)
MONEY_ID=$(read_ct money_schema_id)
# pinned by sha256 and checked right below: retrying on any error cannot let a wrong file through
curl -sSfL --retry 6 --retry-delay 5 --retry-all-errors --connect-timeout 20 "https://raw.githubusercontent.com/$MONEY_REPO/$MONEY_REF/$MONEY_PATH" -o "$WORK/money.xml"
GOT=$(sha256sum "$WORK/money.xml" | cut -d' ' -f1)
[ "$GOT" = "$MONEY_SHA" ] || { echo "FATAL: money schema at $MONEY_REF is $GOT, cluster-tools $REF pins $MONEY_SHA" >&2; exit 1; }
MONEY_VERSION=$(python3 -I -c '
import sys, xml.etree.ElementTree as ET
root = ET.parse(sys.argv[1]).getroot()
print(root.attrib["version"])' "$WORK/money.xml")

cp "$LOCK" "$WORK/lock.before"
python3 -I - "$LOCK" "$REF" "$URL" "$TARBALL_SHA" "$MONEY_REPO" "$MONEY_REF" "$MONEY_PATH" "$MONEY_SHA" "$MONEY_ID" \
    "$MONEY_VERSION" <<'PY'
import json, sys
path, ref, url, tsha, mrepo, mref, mpath, msha, mid, mver = sys.argv[1:]
lock = json.load(open(path))
lock.update({
    "cluster_tools_ref": ref,
    "cluster_tools_tarball_url": url,
    "cluster_tools_tarball_sha256": tsha,
    "money_schema_repo": mrepo,
    "money_schema_ref": mref,
    "money_schema_path": mpath,
    "money_schema_sha256": msha,
    "money_schema_id": int(mid),
    "money_schema_version": int(mver),
})
with open(path, "w") as f:
    json.dump(lock, f, indent=2)
    f.write("\n")
PY
diff -u "$WORK/lock.before" "$LOCK" || true
echo "re-pinned cluster-tools to $REF (tarball $TARBALL_SHA, money schema v$MONEY_VERSION at $MONEY_REF)" >&2

# the T1 core jar follows the money schema commit; its sha256 is the built jar's, never guessed
cp "$T1_LOCK" "$WORK/t1.before"
T1_MOVED=$(python3 -I -c '
import json, sys
path, mref = sys.argv[1:]
lock = json.load(open(path))
if lock.get("core_jar_ref") == mref:
    print("no")
else:
    lock["core_jar_ref"] = mref
    lock["core_jar_sha256"] = ""
    with open(path, "w") as f:
        json.dump(lock, f, indent=2)
        f.write("\n")
    print("yes")' "$T1_LOCK" "$MONEY_REF")
if [ "$T1_MOVED" = yes ]; then
    diff -u "$WORK/t1.before" "$T1_LOCK" || true
    cat >&2 <<EOF
T1: core_jar_ref is now $MONEY_REF and core_jar_sha256 is empty. Pin the jar's sha256 in $(basename "$T1_LOCK") by one of:
  - a core checkout at that commit:
      git -C <core> fetch origin $MONEY_REF && git -C <core> checkout --detach $MONEY_REF
      (cd <core> && mvn -B -pl core-cluster -am -DskipTests package)
      sha256sum <core>/core-cluster/target/core-cluster.jar
  - or push: the t1-build job builds the jar, prints "core-cluster.jar at $MONEY_REF: sha256 <hex>" and fails on the
    empty pin; that hex is the value (the core build is reproducible).
EOF
else
    echo "T1: core_jar_ref is already $MONEY_REF; $(basename "$T1_LOCK") unchanged" >&2
fi
