#!/bin/bash
# Check the freshness of the hudi artifacts in the DuckDB community registry.
#
# Usage:    bash scripts/check_registry_matrix.sh
# Env:      VERSIONS="v2.0.1 v2.0.0 v1.5.6 v1.5.5"   (override the version list)
#           PLATFORMS="linux_amd64 linux_arm64 osx_arm64 osx_amd64 windows_amd64"
#
# Prints one line per artifact: version, platform, HTTP code, Last-Modified.
# After a ref bump, the newest DuckDB line should show fresh dates for every
# non-excluded platform; a 404 there (like osx_amd64 in Dec 2026, issue #30)
# or a stale date means the registry build lagged the release.
#
# windows_amd64 is excluded from registry builds on purpose (hudi-rs cannot
# open Windows drive-letter paths, apache/hudi-rs#825), so its 404 is expected.
set -u
NAME="${NAME:-hudi}"
VERSIONS="${VERSIONS:-v2.0.1 v2.0.0 v1.5.6 v1.5.5}"
PLATFORMS="${PLATFORMS:-linux_amd64 linux_arm64 osx_arm64 osx_amd64 windows_amd64}"
BASE="${BASE:-https://community-extensions.duckdb.org}"

printf '%-8s %-16s %-5s %s\n' version platform http last-modified
for v in $VERSIONS; do
  for p in $PLATFORMS; do
    url="$BASE/$v/$p/$NAME.duckdb_extension.gz"
    hdr=$(curl -sI --max-time 20 "$url" | tr -d '\r')
    code=$(printf '%s\n' "$hdr" | awk 'NR==1{print $2}')
    lm=$(printf '%s\n' "$hdr" | grep -i '^last-modified:' | cut -d' ' -f2-)
    printf '%-8s %-16s %-5s %s\n' "$v" "$p" "${code:-ERR}" "${lm:--}"
  done
done
