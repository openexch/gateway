#!/bin/bash
# Re-pins cluster-tools: one command; it changes dependencies.lock and, when the money schema moves, the T1 core jar
# pin of tests/it/t1-inputs.lock.
#
#   scripts/repin-cluster-tools.sh <40-hex cluster-tools commit sha>
#
# Downloads the source tarball of that commit, computes its sha256, reads the money schema pin from the tree's own
# dependencies.lock (content ids: money_schema_blob and money_schema_sha256), reads that blob from core main's history
# (scripts/fetch-money-schema.sh on a blob:none clone of core: the blob must have been the schema file on core main),
# reads its version, then rewrites the cluster_tools_* and money_schema_* entries of this repository's lock. Nothing is
# taken from a branch tip: the argument is a full commit sha, and it must be on cluster-tools main. Run
# scripts/fetch-cluster-tools.sh afterwards (CI does) to verify the new pin end to end; review the diff it prints before
# committing.
#
# The T1 core jar (core-cluster.jar) is built from a core main commit whose money-schema.xml is money_schema_blob and is
# pinned by that commit and the jar's sha256. When the blob at core_jar_ref is not the new one, core_jar_ref moves to
# the first core main commit that carries the new blob and core_jar_sha256 is emptied: the sha256 is the built jar's, so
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
bash "$HERE/scripts/clone-main.sh" "https://github.com/$REPO.git" "$WORK/ct-main"
git -C "$WORK/ct-main" merge-base --is-ancestor "$REF" refs/remotes/origin/main 2>/dev/null \
    || { echo "FATAL: $REF is not on $REPO main's history; pin a main commit" >&2; exit 1; }
URL="https://codeload.github.com/$REPO/tar.gz/$REF"
curl -sfL --retry 3 "$URL" -o "$WORK/ct.tar.gz"
TARBALL_SHA=$(sha256sum "$WORK/ct.tar.gz" | cut -d' ' -f1)
mkdir "$WORK/x"
tar -xzf "$WORK/ct.tar.gz" -C "$WORK/x" --no-same-owner "cluster-tools-$REF/dependencies.lock"
CT_LOCK="$WORK/x/cluster-tools-$REF/dependencies.lock"

read_ct() { python3 -I -c 'import json,sys; print(json.load(open(sys.argv[1]))[sys.argv[2]])' "$CT_LOCK" "$1"; }
MONEY_REPO=$(read_ct money_schema_repo)
MONEY_BLOB=$(read_ct money_schema_blob)
MONEY_PATH=$(read_ct money_schema_path)
MONEY_SHA=$(read_ct money_schema_sha256)
MONEY_ID=$(read_ct money_schema_id)
bash "$HERE/scripts/clone-main.sh" "https://github.com/$MONEY_REPO.git" "$WORK/core-main"
bash "$HERE/scripts/fetch-money-schema.sh" "$WORK/core-main" "$WORK/money.xml" "$CT_LOCK"
MONEY_VERSION=$(python3 -I -c '
import sys, xml.etree.ElementTree as ET
root = ET.parse(sys.argv[1]).getroot()
print(root.attrib["version"])' "$WORK/money.xml")

cp "$LOCK" "$WORK/lock.before"
python3 -I - "$LOCK" "$REF" "$URL" "$TARBALL_SHA" "$MONEY_REPO" "$MONEY_BLOB" "$MONEY_PATH" "$MONEY_SHA" "$MONEY_ID" \
    "$MONEY_VERSION" <<'PY'
import json, sys
path, ref, url, tsha, mrepo, mblob, mpath, msha, mid, mver = sys.argv[1:]
lock = json.load(open(path))
lock.update({
    "cluster_tools_ref": ref,
    "cluster_tools_tarball_url": url,
    "cluster_tools_tarball_sha256": tsha,
    "money_schema_repo": mrepo,
    "money_schema_blob": mblob,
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
echo "re-pinned cluster-tools to $REF (tarball $TARBALL_SHA, money schema v$MONEY_VERSION blob $MONEY_BLOB)" >&2

# the T1 core jar is built from a core main commit carrying the pinned blob; its sha256 is the built jar's, never guessed
T1_REF=$(python3 -I -c 'import json,sys; print(json.load(open(sys.argv[1]))["core_jar_ref"])' "$T1_LOCK")
T1_BLOB=$(git -C "$WORK/core-main" rev-parse --verify --quiet "$T1_REF:$MONEY_PATH" || true)
cp "$T1_LOCK" "$WORK/t1.before"
if [ "$T1_BLOB" = "$MONEY_BLOB" ] && git -C "$WORK/core-main" merge-base --is-ancestor "$T1_REF" refs/remotes/origin/main; then
    T1_MOVED=no
else
    MONEY_REF=$(git -C "$WORK/core-main" log --reverse --format=%H --find-object="$MONEY_BLOB" refs/remotes/origin/main \
        -- "$MONEY_PATH" | sed -n 1p)
    [ -n "$MONEY_REF" ] || { echo "FATAL: money schema blob $MONEY_BLOB was never $MONEY_PATH on core main" >&2; exit 1; }
    python3 -I -c '
import json, sys
path, mref = sys.argv[1:]
lock = json.load(open(path))
lock["core_jar_ref"] = mref
lock["core_jar_sha256"] = ""
with open(path, "w") as f:
    json.dump(lock, f, indent=2)
    f.write("\n")' "$T1_LOCK" "$MONEY_REF"
    T1_MOVED=yes
fi
if [ "$T1_MOVED" = yes ]; then
    diff -u "$WORK/t1.before" "$T1_LOCK" || true
    cat >&2 <<EOF
T1: core_jar_ref is now $MONEY_REF (the first core main commit with money schema blob $MONEY_BLOB) and core_jar_sha256 is empty. Pin the jar's sha256 in $(basename "$T1_LOCK") by one of:
  - a core checkout at that commit:
      git -C <core> fetch origin $MONEY_REF && git -C <core> checkout --detach $MONEY_REF
      (cd <core> && mvn -B -pl core-cluster -am -DskipTests package)
      sha256sum <core>/core-cluster/target/core-cluster.jar
  - or push: the t1-build job builds the jar, prints "core-cluster.jar at $MONEY_REF: sha256 <hex>" and fails on the
    empty pin; that hex is the value (the core build is reproducible).
EOF
else
    echo "T1: core_jar_ref $T1_REF already carries blob $MONEY_BLOB; $(basename "$T1_LOCK") unchanged" >&2
fi
