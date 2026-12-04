#!/usr/bin/env bash
# Cold TPC-H runs: every query runs in a fresh DuckDB process, so connections and
# caches start empty each time. The views over the tables are created before the
# timer starts, and DuckDB binds a view when it is created, so opening each table
# is not part of the reported time.
#
# usage: tpch_cold.sh <table_root> <sf> <rounds> <out> <label>=<extension|parquet>...
#
#   table_root  directory holding one Hudi table per TPC-H table (customer,
#               lineitem, ...), e.g. s3://<bucket>/tpch/sf10-hudi
#   sf          scale factor of those tables (sets the Q11 fraction)
#   rounds      times each query runs per variant
#   out         file to append "<label> <sf> <round> <query> <ms>" lines to
#   variants    <label>=<path to hudi.duckdb_extension> reads the tables with
#               read_hudi; <label>=parquet reads the same base files with
#               read_parquet('<table>/*.parquet'), which matches the Hudi
#               snapshot only when each file group has one base file (e.g. a
#               table written in one commit)
#
# For each query the variants alternate, in an order that rotates every round.
# A failed run records NaN, and its error goes to <out>.log. Summarize with
# tpch_summary.py.
#
# Environment:
#   TPCH_QUERIES  directory with q1.sql .. q22.sql (required), e.g.
#                 hudi-rs/benchmark/tpch/queries
#   PYTHON        interpreter with the duckdb package (default: python3)
#
# On S3 the extension lists tables with credentials from the AWS_* environment
# variables or the instance role, so export those (and AWS_REGION) first.
set -euo pipefail

if [ $# -lt 5 ]; then
  sed -n '2,30p' "$0" >&2
  exit 2
fi
ROOT=$1; SF=$2; ROUNDS=$3; OUT=$4; shift 4
[[ $ROUNDS =~ ^[1-9][0-9]*$ ]] || { echo "rounds must be a positive integer: $ROUNDS" >&2; exit 2; }
: "${TPCH_QUERIES:?set TPCH_QUERIES to the directory with q1.sql .. q22.sql}"
PY=${PYTHON:-python3}
HERE=$(cd "$(dirname "$0")" && pwd)

specs=("$@"); k=${#specs[@]}
for r in $(seq 1 "$ROUNDS"); do
  for q in $(seq 1 22); do
    for i in $(seq 0 $((k - 1))); do
      spec=${specs[$(( (i + r + q) % k ))]}
      label=${spec%%=*}; ext=${spec#*=}
      ms=$("$PY" "$HERE/tpch_query.py" "$ext" "$ROOT" "$SF" "$TPCH_QUERIES" "$q" 2>>"$OUT.log" | tail -1) || ms=
      echo "$label $SF $r $q ${ms:-NaN}" >> "$OUT"
    done
  done
done
