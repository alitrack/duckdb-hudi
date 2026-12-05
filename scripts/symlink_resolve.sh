#!/usr/bin/env bash
# Regression for the lexical `..` resolution across a symlinked directory
# (C1-2): with `link -> /tmp/<other>` and the fixture only under `<other>`,
# `file:///tmp/base/link/../fixture` must open `/tmp/<other>/fixture`
# (POSIX semantics), never `/tmp/base/fixture`.
#
# Usage: scripts/symlink_resolve.sh <extension> [duckdb-bin]
set -euo pipefail

EXT="${1:?usage: symlink_resolve.sh <extension> [duckdb-bin]}"
DB="${2:-duckdb}"
# gate.sh-style absolute path: this script is run from anywhere.
EXT="$(cd "$(dirname "$EXT")" && pwd -P)/$(basename "$EXT")"
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
FIX="${SCRIPT_DIR}/../test/fixture/cow_v6_nonpartitioned"

ROOT=$(mktemp -d /tmp/hudi_symtest.XXXXXX)
trap 'rm -rf "$ROOT"' EXIT

# physical layout:  $ROOT/real/fixture  (the table)
# Discriminating layout for C1-2 (the symlink must point OUTSIDE the base
# dir, so POSIX and lexical resolution diverge):
#   $ROOT/d/link -> $ROOT/other/x   (symlink into another subtree)
#   $ROOT/other/t/                  (the Hudi table; 4 rows)
mkdir -p "$ROOT/d" "$ROOT/other/x"
cp -r "$FIX" "$ROOT/other/t"
ln -s "$ROOT/other/x" "$ROOT/d/link"
DIR=$(cd "$ROOT" && pwd -P)

q() { ("$DB" -unsigned -csv -c "LOAD '$EXT'; $1" 2>/dev/null || true) | tail -1 | tr -d '\r'; }
PASS=0; FAIL=0
ok()  { PASS=$((PASS+1)); printf '  ok   %-30s = %s\n' "$1" "$2"; }
bad() { FAIL=$((FAIL+1)); printf '  FAIL %-30s got=%q\n' "$1" "$2"; }

# via symlink with a `..` hop: POSIX resolves to $ROOT/other/t -> 4 rows;
# the old lexical walk lands on $ROOT/d/t and errors.
n=$(q "SELECT count(*) FROM hudi_scan('file://$DIR/d/link/../t');")
[ "$n" = "4" ] && ok "symlink + .. hop" "$n" || bad "symlink + .. hop" "$n"

# the lexical rewriting would have targeted $ROOT/d/t; that path must stay
# unreadable (it must not have been created by the resolver).
if [ "$(q "SELECT count(*) FROM hudi_scan('file://$DIR/d/t');")" = "4" ]; then
  bad "lexical target unexpectedly readable" "4"
else
  ok "lexical target stays unreadable" "error as expected"
fi

# sanity: the physical path still reads 4 rows.
n=$(q "SELECT count(*) FROM hudi_scan('file://$DIR/other/t');")
[ "$n" = "4" ] && ok "plain physical path" "$n" || bad "plain physical path" "$n"

echo "== symlink_resolve: $PASS passed, $FAIL failed =="
[ "$FAIL" = "0" ]
