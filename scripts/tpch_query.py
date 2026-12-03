"""Run one TPC-H query in a fresh DuckDB connection and print each run's time in ms.

usage: tpch_query.py <extension|parquet> <table_root> <sf> <queries_dir> <query> [<runs>]

With an extension path, views read each table with read_hudi; with `parquet`,
they read the same base files with read_parquet. The query runs <runs> times
(default 1) in the same connection, and each time, on its own line, covers
every statement of the query. Creating the views binds them, which opens each
table, so that happens before the first timer starts. Driven by tpch_cold.sh
and tpch_warm.sh.
"""
import sys
import time

import duckdb

TABLES = ["customer", "lineitem", "nation", "orders", "part", "partsupp", "region", "supplier"]

ext, root, sf, queries, q = sys.argv[1], sys.argv[2].rstrip("/"), float(sys.argv[3]), sys.argv[4], int(sys.argv[5])
runs = int(sys.argv[6]) if len(sys.argv) > 6 else 1
fmt = "parquet" if ext == "parquet" else "hudi"

con = duckdb.connect(config={"allow_unsigned_extensions": "true"})
if fmt == "hudi":
    con.execute(f"LOAD '{ext}'")
if root.startswith("s3://"):
    con.execute("INSTALL httpfs")
    con.execute("LOAD httpfs")
    con.execute("CREATE OR REPLACE SECRET tpch_s3 (TYPE s3, PROVIDER credential_chain)")
con.execute(f"CREATE SCHEMA {fmt}")
for t in TABLES:
    src = f"read_hudi('{root}/{t}')" if fmt == "hudi" else f"read_parquet('{root}/{t}/*.parquet')"
    con.execute(f"CREATE VIEW {fmt}.{t} AS SELECT * FROM {src}")
con.execute(f"USE {fmt}")

with open(f"{queries}/q{q}.sql") as f:
    sql = f.read().replace("${Q11_FRACTION}", f"{0.0001 / sf:.10f}")
statements = [s for s in sql.split(";") if any(l.strip() and not l.strip().startswith("--") for l in s.splitlines())]

for _ in range(runs):
    start = time.perf_counter()
    for s in statements:
        con.execute(s).fetchall()
    print(f"{(time.perf_counter() - start) * 1000:.1f}", flush=True)
