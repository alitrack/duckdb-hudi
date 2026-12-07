#!/usr/bin/env bash
# Regression for the host-policy bypass (C4-F1 / C4-F2):
# the kernel's NATIVE I/O (hudi_scan local default, hudi_info/files/mdt/
# commits/stats) must not reach files the host forbids: a local read is
# blocked by enable_external_access=false and by
# disabled_filesystems='LocalFileSystem' the same way read_parquet is.
# Reproduces the bypass as script-level tests (they FAIL before the fix).
#
# Usage: scripts/permission_gate.sh <extension> [duckdb-bin]
set -euo pipefail

EXT="${1:?usage: permission_gate.sh <extension> [duckdb-bin]}"
DB="${2:-duckdb}"
EXT="$(cd "$(dirname "$EXT")" && pwd -P)/$(basename "$EXT")"
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
FIX="${SCRIPT_DIR}/../test/fixture/cow_v6_nonpartitioned"

TMP=$(mktemp -d /tmp/hudi_perm.XXXXXX)
trap 'rm -rf "$TMP"' EXIT
cp -r "$FIX" "$TMP/table"
canon() { ( cd "$1" && pwd -P ); }
DIR=$(canon "$TMP")
PARQUET=$(find "$DIR/table" -name '*.parquet' | head -1)

q()   { ("$DB" -unsigned -csv -c "LOAD '$EXT'; $1" 2>/dev/null || true) | tail -1 | tr -d '\r'; }
out() { { timeout 90 "$DB" -unsigned -c "LOAD '$EXT'; $1" 2>&1 || true; }; }
outt() { { timeout 25 "$DB" -unsigned -c "LOAD '$EXT'; $1" 2>&1 || true; }; }
PASS=0; FAIL=0
ok()  { PASS=$((PASS+1)); printf '  ok   %-38s = %s\n' "$1" "$2"; }
bad() { FAIL=$((FAIL+1)); printf '  FAIL %-38s got=%q\n' "$1" "$2"; }

# 1) Controls: without policy, everything works and read_parquet is readable.
n=$(q "SELECT count(*) FROM hudi_scan('$DIR/table');")
[ "$n" = "4" ] && ok "control: hudi_scan" "$n" || bad "control: hudi_scan" "$n"
if out "SELECT hudi_info('$DIR/table');" | grep -q '^Error:'; then
  bad "control: hudi_info" "unexpected Error:"
else
  ok "control: hudi_info" "table info"
fi
n=$(q "SELECT count(*) FROM read_parquet('$PARQUET');")
[ "$n" = "3" ] && ok "control: read_parquet(one file)" "$n" || bad "control: read_parquet(one file)" "$n"

# 2) enable_external_access=false: the native Hudi paths (scan + metadata)
#    must refuse the file, not reach it through the kernel's object store.
#    (DuckDB core's own in-session read_parquet behavior is core's business
#    and is asserted nowhere here.)
if out "SET enable_external_access=false; SELECT count(*) FROM hudi_scan('$DIR/table');" | grep -qiE 'permission|denied'; then
  ok "enable_external_access=0: hudi_scan" "denied"
else
  bad "enable_external_access=0: hudi_scan" "native read anyway"
fi
if out "SET enable_external_access=false; SELECT hudi_info('$DIR/table');" | grep -qiE 'permission|denied|^Error:'; then
  ok "enable_external_access=0: hudi_info" "denied"
else
  bad "enable_external_access=0: hudi_info" "native read anyway"
fi

# 3) disabled_filesystems='LocalFileSystem': the metadata functions must not
#    bypass the disabled file system to aggregate the table.
if out "SET disabled_filesystems='LocalFileSystem'; SELECT hudi_info('$DIR/table');" | grep -qiE 'disabled file system|permission'; then
  ok "disabled_fs: hudi_info" "denied"
else
  bad "disabled_fs: hudi_info" "native read anyway"
fi
if out "SET disabled_filesystems='LocalFileSystem'; SELECT count(*) FROM hudi_mdt('$DIR/table');" | grep -qiE 'disabled file system|permission'; then
  ok "disabled_fs: hudi_mdt" "denied"
else
  bad "disabled_fs: hudi_mdt" "native read anyway"
fi
if out "SET disabled_filesystems='LocalFileSystem'; SELECT count(*) FROM hudi_scan('$DIR/table');" | grep -qiE 'disabled file system|permission'; then
  ok "disabled_fs: hudi_scan" "denied"
else
  bad "disabled_fs: hudi_scan" "native read anyway"
fi

# 4) An unrelated disabled file system must not over-block.
n=$(q "SET disabled_filesystems='NoSuchFileSystem'; SELECT count(*) FROM hudi_scan('$DIR/table');")
[ "$n" = "4" ] && ok "unrelated disabled_fs: hudi_scan" "$n" || bad "unrelated disabled_fs: hudi_scan" "$n"

# 5) The remote native path (s3) must be denied by policy BEFORE any network
#    I/O — the un-gated fallback opened a connection to the (dead) endpoint.
if out "SET enable_external_access=false; SELECT count(*) FROM hudi_scan('s3://127.0.0.1:9/table');" | grep -qiE 'permission|denied'; then
  ok "enable_external_access=0: s3 scan" "denied before I/O"
else
  bad "enable_external_access=0: s3 scan" "attempted network I/O"
fi
# The kernel parses schemes case-insensitively, so a capitalized scheme must
# be policed exactly like its lowercase spelling (IsRemoteFile is not).
if out "SET enable_external_access=false; SELECT count(*) FROM hudi_scan('S3://127.0.0.1:9/table');" | grep -qiE 'permission|denied'; then
  ok "enable_external_access=0: upper-s3" "denied before I/O"
else
  bad "enable_external_access=0: upper-s3" "case-sensitivity bypass"
fi
# gs/az ride the same egress kill-switch set; az spells also exist lowercased
# only in DuckDB's prefix table, so they are policed explicitly.
if out "SET enable_external_access=false; SELECT count(*) FROM hudi_scan('gs://127.0.0.1:9/table');" | grep -qiE 'permission|denied'; then
  ok "enable_external_access=0: gs scan" "denied before I/O"
else
  bad "enable_external_access=0: gs scan" "attempted network I/O"
fi
if out "SET enable_external_access=false; SELECT count(*) FROM hudi_scan('abfs://127.0.0.1:9/table');" | grep -qiE 'permission|denied'; then
  ok "enable_external_access=0: abfs scan" "denied before I/O"
else
  bad "enable_external_access=0: abfs scan" "attempted network I/O"
fi
if outt "SET disabled_filesystems='S3FileSystem'; SELECT count(*) FROM hudi_scan('s3://127.0.0.1:9/table');" | grep -qiE 'disabled file system|permission'; then
  ok "disabled_fs S3: s3 scan" "denied before I/O"
else
  bad "disabled_fs S3: s3 scan" "attempted network I/O"
fi
if outt "SET disabled_filesystems='LocalFileSystem'; SELECT count(*) FROM hudi_scan('s3://127.0.0.1:9/table');" | grep -qiE 'permission|denied|disabled'; then
  bad "disabled_fs Local: s3 scan" "over-blocked a remote uri"
else
  ok "disabled_fs Local: s3 scan" "not over-blocked"
fi
# Control: without policy the s3 open fails as plain I/O (dead endpoint),
# never as a policy denial.
if outt "SELECT count(*) FROM hudi_scan('s3://127.0.0.1:9/table');" | grep -qiE 'permission|denied'; then
  bad "control: s3 scan" "over-blocked"
else
  ok "control: s3 scan" "I/O error (attempts allowed)"
fi

echo "== permission_gate: $PASS passed, $FAIL failed =="
[ "$FAIL" = "0" ]
