#!/bin/bash
# Fetches and VERIFIES the cluster-tools source tree this repository pins in dependencies.lock, and the inputs
# its build needs. Nothing is trusted by name, branch or version string:
#
#   1. the source tarball of cluster_tools_ref is downloaded (or taken from the cache) and its sha256 must equal
#      cluster_tools_tarball_sha256; the URL must name the same commit; the tarball must hold exactly one top
#      directory, cluster-tools-<ref>. A mismatch refuses, names both values and leaves nothing extracted;
#   2. the money schema pin of the extracted tree's own lock (money_schema_blob and money_schema_sha256, content ids)
#      must equal this lock's (one schema for the client library and for this repository);
#   3. (unless --verify-only) the tree's own scripts/fetch-deps.sh fetches and verifies Aeron, sbe-tool, agrona and
#      the core feed harness jar against the tree's lock (the archive follow library's build, WITH_BRIDGE, refuses to
#      configure without the harness the tree pins), and the three wire schemas are fetched and verified: the money
#      schema by content from core main's history (scripts/fetch-money-schema.sh, a blob:none clone of core kept in
#      <cache-dir>/core-main), the match and ME journal schemas at the tree's pinned commits.
#
# Usage: scripts/fetch-cluster-tools.sh <cache-dir> [--verify-only]
# Prints the cmake arguments for the cluster-tools build on stdout, one per line:
#   -DCLUSTER_TOOLS_SOURCE_DIR=<cache>/cluster-tools-<ref>   (not a cluster-tools option: build-cluster-tools.sh reads it)
#   -DCT_BUILD_SOURCE_SHA=<ref> -DAERON_TARBALL=... -DSBE_CLASSPATH=... -DMONEY_SCHEMA=... -DMATCH_SCHEMA=...
#   -DME_JOURNAL_SCHEMA=... -DCT_FEED_HARNESS_JAR=...
#
# Env: GW_LOCK         the lock to read (default: dependencies.lock next to this script's parent)
#      FETCH_OFFLINE=1 never download: verify what is in the cache only
#      CT_ARTIFACT_BASE_URL  where the feed harness jar is downloaded from (default: the releases of the core repository
#                      this lock names as money_schema_repo, https://github.com/<money_schema_repo>)
#      CT_FEED_HARNESS_JAR   a local harness jar, accepted only when its sha256 is the one the tree's lock pins
#      PRUNE_CACHE=1   delete what an older lock left in <cache-dir>: the tarball, tree and schemas of any other
#                      cluster-tools ref and, unless --verify-only, every file of ct-deps the tree's fetch-deps.sh did not
#                      name (CI restores the cache of an older lock and prunes it, so it never accumulates past pins)
set -euo pipefail

usage() { echo "usage: $0 <cache-dir> [--verify-only]" >&2; exit 64; }
[ $# -ge 1 ] && [ $# -le 2 ] || usage
VERIFY_ONLY=0
if [ $# -eq 2 ]; then
    [ "$2" = "--verify-only" ] || usage
    VERIFY_ONLY=1
fi

HERE=$(cd "$(dirname "$0")/.." && pwd)
LOCK=${GW_LOCK:-$HERE/dependencies.lock}
[ -f "$LOCK" ] || { echo "FATAL: no lock at $LOCK" >&2; exit 1; }
CACHE=$(mkdir -p "$1" && cd "$1" && pwd)

lockOf() { # file key
    python3 -I -c 'import json,sys; v=json.load(open(sys.argv[1]))[sys.argv[2]]; print(v)' "$1" "$2"
}
lock() { lockOf "$LOCK" "$1"; }

fetch_verified() { # url expected-sha256 destination
    local url=$1 want=$2 dest=$3
    if [ ! -f "$dest" ]; then
        if [ "${FETCH_OFFLINE:-0}" = "1" ]; then
            echo "FATAL: $dest missing and FETCH_OFFLINE=1" >&2
            exit 1
        fi
        # Every file is pinned by sha256 and checked below, so retrying on any error (a 429 or 5xx included) can never
        # let a wrong file through; it only rides out a short outage.
        echo "downloading $url" >&2
        curl -sSfL --retry 6 --retry-delay 5 --retry-all-errors --connect-timeout 20 "$url" -o "$dest.tmp"
        mv "$dest.tmp" "$dest"
    fi
    local got
    got=$(sha256sum "$dest" | cut -d' ' -f1)
    if [ "$got" != "$want" ]; then
        echo "FATAL: sha256 mismatch for $dest ($url)" >&2
        echo "  the lock pins $want" >&2
        echo "  the file is   $got" >&2
        exit 1
    fi
    echo "verified $(basename "$dest") $got" >&2
}

REF=$(lock cluster_tools_ref)
TARBALL_SHA=$(lock cluster_tools_tarball_sha256)
TARBALL_URL=$(lock cluster_tools_tarball_url)
MONEY_BLOB=$(lock money_schema_blob)
MONEY_SHA=$(lock money_schema_sha256)

[[ "$REF" =~ ^[0-9a-f]{40}$ ]] || { echo "FATAL: cluster_tools_ref must be a 40-hex commit sha, got '$REF'" >&2; exit 1; }
[[ "$TARBALL_SHA" =~ ^[0-9a-f]{64}$ ]] || { echo "FATAL: cluster_tools_tarball_sha256 must be 64 hex, got '$TARBALL_SHA'" >&2; exit 1; }
[[ "$MONEY_BLOB" =~ ^[0-9a-f]{40}$ ]] || { echo "FATAL: money_schema_blob must be a 40-hex git blob id, got '$MONEY_BLOB'" >&2; exit 1; }
[[ "$MONEY_SHA" =~ ^[0-9a-f]{64}$ ]] || { echo "FATAL: money_schema_sha256 must be 64 hex, got '$MONEY_SHA'" >&2; exit 1; }
case "$TARBALL_URL" in
    *"$REF"*) ;;
    *) echo "FATAL: cluster_tools_tarball_url does not name cluster_tools_ref $REF: $TARBALL_URL" >&2; exit 1 ;;
esac

# 1. the tarball, by sha256, then its layout
TARBALL="$CACHE/cluster-tools-$REF.tar.gz"
fetch_verified "$TARBALL_URL" "$TARBALL_SHA" "$TARBALL"
SRC="$CACHE/cluster-tools-$REF"
STAGE="$CACHE/.extract-$REF"
rm -rf "$STAGE" "$SRC"
mkdir -p "$STAGE"
tar -xzf "$TARBALL" -C "$STAGE" --no-same-owner
TOP=$(find "$STAGE" -mindepth 1 -maxdepth 1 -printf '%f\n')
if [ "$TOP" != "cluster-tools-$REF" ]; then
    rm -rf "$STAGE"
    echo "FATAL: the tarball's top directory is '$TOP', expected exactly cluster-tools-$REF" >&2
    exit 1
fi
mv "$STAGE/$TOP" "$SRC"
rmdir "$STAGE"

# 2. one money schema for the client library and for this repository
CT_LOCK="$SRC/dependencies.lock"
CT_MONEY_BLOB=$(lockOf "$CT_LOCK" money_schema_blob)
CT_MONEY_SHA=$(lockOf "$CT_LOCK" money_schema_sha256)
if [ "$CT_MONEY_BLOB" != "$MONEY_BLOB" ] || [ "$CT_MONEY_SHA" != "$MONEY_SHA" ]; then
    echo "FATAL: cluster-tools $REF pins the money schema blob $CT_MONEY_BLOB ($CT_MONEY_SHA)," >&2
    echo "  this lock pins $MONEY_BLOB ($MONEY_SHA): re-pin with scripts/repin-cluster-tools.sh" >&2
    exit 1
fi
if [ "$(lockOf "$CT_LOCK" money_schema_id)" != "$(lock money_schema_id)" ]; then
    echo "FATAL: money_schema_id differs between this lock and cluster-tools $REF" >&2
    exit 1
fi
echo "verified cluster-tools $REF (money schema blob $MONEY_BLOB $MONEY_SHA)" >&2

prune() { # path: delete it and say so
    rm -rf "$1"
    echo "pruned ${1#"$CACHE"/}" >&2
}
if [ "${PRUNE_CACHE:-0}" = "1" ]; then
    for entry in "$CACHE"/cluster-tools-* "$CACHE"/schemas-* "$CACHE"/.extract-*; do
        [ -e "$entry" ] || continue
        case "$(basename "$entry")" in
            "cluster-tools-$REF" | "cluster-tools-$REF.tar.gz" | "schemas-$REF") ;;
            *) prune "$entry" ;;
        esac
    done
fi

echo "-DCLUSTER_TOOLS_SOURCE_DIR=$SRC"
echo "-DCT_BUILD_SOURCE_SHA=$REF"
if [ "$VERIFY_ONLY" = "1" ]; then
    exit 0
fi

# 3. the tree's own third-party inputs (its script verifies them against its lock), then the wire schemas
CT_DEPS_ARGS=$(CT_ARTIFACT_BASE_URL=${CT_ARTIFACT_BASE_URL:-https://github.com/$(lock money_schema_repo)} \
    bash "$SRC/scripts/fetch-deps.sh" "$CACHE/ct-deps" --harness)
printf '%s\n' "$CT_DEPS_ARGS"
if [ "${PRUNE_CACHE:-0}" = "1" ]; then
    # keep the files the tree's fetch-deps.sh named (-DAERON_TARBALL=<file>, -DSBE_CLASSPATH=<jar>:<jar>, ...)
    CT_DEPS_KEEP=$(printf '%s\n' "$CT_DEPS_ARGS" | sed 's/^-D[A-Z_]*=//' | tr ':' '\n')
    for entry in "$CACHE/ct-deps"/* "$CACHE/ct-deps"/.[!.]*; do
        [ -e "$entry" ] || continue
        printf '%s\n' "$CT_DEPS_KEEP" | grep -qxF -- "$entry" || prune "$entry"
    done
fi

raw() { # repo ref path
    echo "https://raw.githubusercontent.com/$1/$2/$3"
}
SCHEMAS="$CACHE/schemas-$REF"
mkdir -p "$SCHEMAS"
MONEY_FILE="$SCHEMAS/money-schema-$MONEY_SHA.xml"
if [ -f "$MONEY_FILE" ] && [ "$(sha256sum "$MONEY_FILE" | cut -d' ' -f1)" = "$MONEY_SHA" ]; then
    echo "verified $(basename "$MONEY_FILE") $MONEY_SHA (cached)" >&2
else
    [ "${FETCH_OFFLINE:-0}" = "1" ] && { echo "FATAL: FETCH_OFFLINE=1 and $MONEY_FILE is not cached" >&2; exit 1; }
    CORE_MAIN="$CACHE/core-main"
    if [ -d "$CORE_MAIN/.git" ]; then
        git -C "$CORE_MAIN" fetch --quiet --filter=blob:none origin +refs/heads/main:refs/remotes/origin/main
    else
        rm -rf "$CORE_MAIN"
        git clone --quiet --filter=blob:none --no-checkout "https://github.com/$(lock money_schema_repo).git" "$CORE_MAIN"
    fi
    bash "$HERE/scripts/fetch-money-schema.sh" "$CORE_MAIN" "$MONEY_FILE" "$LOCK"
fi
MATCH_SHA=$(lockOf "$CT_LOCK" match_schema_sha256)
fetch_verified "$(raw "$(lockOf "$CT_LOCK" match_schema_repo)" "$(lockOf "$CT_LOCK" match_schema_ref)" \
    "$(lockOf "$CT_LOCK" match_schema_path)")" "$MATCH_SHA" "$SCHEMAS/order-schema-$MATCH_SHA.xml"
JOURNAL_SHA=$(lockOf "$CT_LOCK" me_journal_schema_sha256)
fetch_verified "$(raw "$(lockOf "$CT_LOCK" me_journal_schema_repo)" "$(lockOf "$CT_LOCK" me_journal_schema_ref)" \
    "$(lockOf "$CT_LOCK" me_journal_schema_path)")" "$JOURNAL_SHA" "$SCHEMAS/me-journal-schema-$JOURNAL_SHA.xml"
echo "-DMONEY_SCHEMA=$SCHEMAS/money-schema-$MONEY_SHA.xml"
echo "-DMATCH_SCHEMA=$SCHEMAS/order-schema-$MATCH_SHA.xml"
echo "-DME_JOURNAL_SCHEMA=$SCHEMAS/me-journal-schema-$JOURNAL_SHA.xml"
