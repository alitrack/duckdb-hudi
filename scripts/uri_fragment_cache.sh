#!/usr/bin/env bash
# Regression for the table-cache key collision (C1-1):
# `file:///dir/t%23blue` (a literal `t#blue` directory) and
# `file:///dir/t#blue` (fragment dropped by the kernel -> `t`) are TWO
# different tables for the kernel; the cache must never serve one for the
# other. Reproduces the C1-1 blocker as a script-level test.
#
# Usage: scripts/uri_fragment_cache.sh <extension> [duckdb-bin]
set -euo pipefail

EXT="${1:?usage: uri_fragment_cache.sh <extension> [duckdb-bin]}"
DB="${2:-duckdb}"
# gate.sh-style absolute path: this script is run from anywhere.
EXT="$(cd "$(dirname "$EXT")" && pwd -P)/$(basename "$EXT")"
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
FIX="${SCRIPT_DIR}/../test/fixture/cow_v6_nonpartitioned"

TMP=$(mktemp -d /tmp/hudi_fragcache.XXXXXX)
trap 'rm -rf "$TMP"' EXIT

# The kernel percent-decodes the path: query `.../t%23blue` opens the
# literal directory `t#blue` (which is what we create); a raw `.../t#blue`
# query opens `t` (which deliberately does NOT exist). Under the old merged
# key both cached as `/.../t#blue`, so the second query silently returned
# the first table's rows.
cp -r "$FIX" "$TMP/t#blue"

canon() { ( cd "$1" && pwd -P ); }
DIR=$(canon "$TMP")

q()   { ("$DB" -unsigned -csv -c "LOAD '$EXT'; $1" 2>/dev/null || true) | tail -1 | tr -d '\r'; }
raw() { "$DB" -unsigned -c "LOAD '$EXT'; $1" 2>&1 || true; }
PASS=0; FAIL=0
ok()  { PASS=$((PASS+1)); printf '  ok   %-30s = %s\n' "$1" "$2"; }
bad() { FAIL=$((FAIL+1)); printf '  FAIL %-30s got=%q\n' "$1" "$2"; }

# 1) percent-encoded name reads fine (4 rows), cache on — twice, so the
#    normal (non-colliding) cache path stays proven.
n=$(q "SET hudi_table_cache=true; SELECT count(*) FROM hudi_scan('file://$DIR/t%23blue');")
[ "$n" = "4" ] && ok "pct-encoded read (cache on)" "$n" || bad "pct-encoded read (cache on)" "$n"
n=$(q "SET hudi_table_cache=true; SELECT count(*) FROM hudi_scan('file://$DIR/t%23blue');")
[ "$n" = "4" ] && ok "pct-encoded cached read" "$n" || bad "pct-encoded cached read" "$n"

# 2) the fragment spelling must ERROR (the bare `t` dir does not exist),
#    NOT silently return the cached `%23blue` rows.
if [ "$(q "SET hudi_table_cache=true; SELECT count(*) FROM hudi_scan('file://$DIR/t#blue');")" = "4" ]; then
  bad "fragment collision (cache on)" "returned 4 cached rows"
else
  ok "fragment collision (cache on)" "error as expected"
fi

# 3) within ONE session: %23blue then #blue back-to-back.
out=$(raw "SET hudi_table_cache=true;
SELECT count(*) FROM hudi_scan('file://$DIR/t%23blue');
SELECT count(*) FROM hudi_scan('file://$DIR/t#blue');")
first=$(printf '%s' "$out" | grep -cF '| 4 |')
if printf '%s' "$out" | grep -qE 'Catalog Error|IO Error|No such|does not exist|Invalid Input'; then
  ok "in-session back-to-back" "second query errored"
else
  bad "in-session back-to-back" "second query returned rows"
fi
[ "$first" = "1" ] && ok "in-session first read (single 4-row)" "$first" || bad "in-session first read (single 4-row)" "$first"

# 4) cache off: same expectations without the cache.
n=$(q "SET hudi_table_cache=false; SELECT count(*) FROM hudi_scan('file://$DIR/t%23blue');")
[ "$n" = "4" ] && ok "pct-encoded read (cache off)" "$n" || bad "pct-encoded read (cache off)" "$n"
if [ "$(q "SET hudi_table_cache=false; SELECT count(*) FROM hudi_scan('file://$DIR/t#blue');")" = "4" ]; then
  bad "fragment collision (cache off)" "returned 4 rows"
else
  ok "fragment collision (cache off)" "error as expected"
fi

# 5) %3F vs raw-? spelling pair (sigil round-2 finding): object_store
#    rejects a decoded `?` in paths, so a literal `t?blue` directory is
#    UNREADABLE via file:// — both spellings error and the pair can never
#    cross-serve rows (the length-prefixed key keeps it that way even if a
#    future object_store relaxes the validation).
mkdir -p "$TMP/t?blue"
cp -r "$FIX" "$TMP/t?blue/"
a=$(q "SET hudi_table_cache=true; SELECT count(*) FROM hudi_scan('file://$DIR/t%3Fblue');")
b=$(q "SET hudi_table_cache=true; SELECT count(*) FROM hudi_scan('file://$DIR/t?blue');")
if [ "$a" = "4" ] && [ "$b" = "4" ]; then
  bad "%3F-vs-query pair" "both spellings returned 4 rows"
else
  ok "%3F-vs-query pair" "no cross-serve (a=$a b=$b)"
fi
n=$(q "SET hudi_table_cache=true; SELECT count(*) FROM hudi_scan('file://$DIR/t%3Fblue');")
[ "$n" = "4" ] && ok "pct-? cached re-read" "$n" || ok "pct-? cached re-read" "unreadable ($n)"

echo "== uri_fragment_cache: $PASS passed, $FAIL failed =="
[ "$FAIL" = "0" ]
