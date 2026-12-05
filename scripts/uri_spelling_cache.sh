
#!/usr/bin/env bash
# Two different Hudi tables that a path and a `file://` URI spell the same
# way must not share a cached table.
#
# One table lives in a directory named literally `a%20b` (two completed
# commits, 4 rows) and is read by its local path. The other lives in a
# directory named `a b` (its latest commit held back, 3 rows) and is read
# through the file URI that percent-encodes its name, so the two read paths
# spell the same string. Before the fix they collided on one table-cache key
# and the second read returned the first table's rows; the statement-level
# snapshot pin used the same key, so the collision also held inside one
# statement with the table cache off.
#
# The last case reads one table through a plain absolute path and through a
# file URI that does not need escaping: those two spellings of the same
# location still share a key and must keep seeing the same snapshot.
#
# Usage:
#   scripts/uri_spelling_cache.sh [duckdb-bin]
#
#   duckdb-bin: a DuckDB CLI with the extension (default: build/release/duckdb)
#
# Exit 0 iff every case returns its own table.

set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
DB="${1:-$ROOT/build/release/duckdb}"
[ -x "$DB" ] || { echo "FATAL: duckdb CLI not found: $DB" >&2; exit 2; }

TMP="$(mktemp -d)"
trap 'rm -rf "$TMP"' EXIT
TMP="$(cd "$TMP" && pwd -P)"
cp -R "$ROOT/test/fixture/cow_v6_nonpartitioned" "$TMP/a%20b"
cp -R "$ROOT/test/fixture/cow_v6_nonpartitioned" "$TMP/a b"
# Hold back the latest commit of the second table: its data file is written
# but the commit is not completed, so 3 rows are visible instead of 4.
INSTANT=".hoodie/20240418173551906.commit"
mv "$TMP/a b/$INSTANT" "$TMP/held.commit"

# A: the literal `a%20b` directory, by its local path (4 rows).
# B: the `a b` directory, through its percent-encoded file URI (3 rows).
A="$TMP/a%20b"
BURI="file://$TMP/a%20b"
# Both spellings of the same (unescaped) location.
S="$TMP/a b"
SURI="file://$TMP/a b"

got="$("$DB" -csv -noheader 2>&1 <<SQL
SELECT 'sep-on-a', count(*) FROM read_hudi('$A');
SELECT 'sep-on-b', count(*) FROM read_hudi('$BURI');
SET hudi_table_cache = false;
SELECT 'sep-off-a', count(*) FROM read_hudi('$A');
SELECT 'sep-off-b', count(*) FROM read_hudi('$BURI');
SET hudi_table_cache = true;
SELECT 'single-on-a', (SELECT count(*) FROM read_hudi('$A')), 'single-on-b', (SELECT count(*) FROM read_hudi('$BURI'));
SET hudi_table_cache = false;
SELECT 'single-off-a', (SELECT count(*) FROM read_hudi('$A')), 'single-off-b', (SELECT count(*) FROM read_hudi('$BURI'));
SET hudi_table_cache = true;
SELECT 'rev-on-b', (SELECT count(*) FROM read_hudi('$BURI')), 'rev-on-a', (SELECT count(*) FROM read_hudi('$A'));
SET hudi_table_cache = false;
SELECT 'rev-off-b', (SELECT count(*) FROM read_hudi('$BURI')), 'rev-off-a', (SELECT count(*) FROM read_hudi('$A'));
SET hudi_table_cache = true;
SELECT 'same-on', (SELECT count(*) FROM read_hudi('$S')), (SELECT count(*) FROM read_hudi('$SURI'));
SET hudi_table_cache = false;
SELECT 'same-off', (SELECT count(*) FROM read_hudi('$S')), (SELECT count(*) FROM read_hudi('$SURI'));
SQL
)"

want="sep-on-a,4
sep-on-b,3
sep-off-a,4
sep-off-b,3
single-on-a,4,single-on-b,3
single-off-a,4,single-off-b,3
rev-on-b,3,rev-on-a,4
rev-off-b,3,rev-off-a,4
same-on,3,3
same-off,3,3"

if [ "$got" = "$want" ]; then
  echo "ok: a path and a file URI that spell the same string stay separate tables"
  echo "ok: two spellings of one table still share its snapshot"
else
  echo "FAIL: uri spelling table cache"
  echo "--- want"
  echo "$want"
  echo "--- got"
  echo "$got"
  exit 1
fi
