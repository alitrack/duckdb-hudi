"""Summarize tpch_cold.sh or tpch_warm.sh output: per variant and scale factor,
the sum over queries of each query's median time across rounds (cold) or timed
runs (warm).

usage: tpch_summary.py <out> [<baseline label>]

A query counts toward the totals only if every variant ran it at least once and
no run of it failed, so the totals compare the same queries. With a baseline
label (e.g. parquet), each total also shows its ratio to the baseline's.
"""
import collections
import math
import statistics
import sys

path = sys.argv[1]
baseline = sys.argv[2] if len(sys.argv) > 2 else None

runs = collections.defaultdict(list)
for line in open(path):
    parts = line.split()
    if len(parts) != 5:
        continue
    label, sf, _, q, ms = parts
    try:
        value = float(ms)
    except ValueError:
        value = math.nan
    runs[(float(sf), label, int(q))].append(value)

for sf in sorted({k[0] for k in runs}):
    labels = sorted({k[1] for k in runs if k[0] == sf})
    queries = sorted({k[2] for k in runs if k[0] == sf})
    complete = [
        q for q in queries
        if all(runs.get((sf, l, q)) and not any(map(math.isnan, runs[(sf, l, q)])) for l in labels)
    ]
    dropped = sorted(set(range(1, 23)) - set(complete))
    counts = sorted({len(runs[(sf, l, q)]) for l in labels for q in complete}) or [0]
    runs_each = f"{counts[0]}" if counts[0] == counts[-1] else f"{counts[0]}-{counts[-1]}"
    note = f", missing or failed: {' '.join(f'Q{q}' for q in dropped)}" if dropped else ""
    print(f"SF{sf:g}: {len(complete)} queries, {runs_each} run(s) each{note}")
    if not complete:
        continue
    totals = {l: sum(statistics.median(runs[(sf, l, q)]) for q in complete) / 1000 for l in labels}
    for l in labels:
        ratio = f"  {totals[l] / totals[baseline]:.2f}x" if totals.get(baseline) else ""
        print(f"  {l:<16} {totals[l]:9.2f} s{ratio}")
