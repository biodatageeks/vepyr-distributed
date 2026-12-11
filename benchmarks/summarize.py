#!/usr/bin/env python3
"""Summarize n=5 GCP benchmark results from benchmarks/gcp_n5_results.jsonl."""

from collections import defaultdict
import json
from pathlib import Path
import statistics
import sys


def main() -> None:
    jsonl_path = (
        Path(sys.argv[1])
        if len(sys.argv) > 1
        else Path(__file__).parent / "gcp_n5_results.jsonl"
    )
    rows = [json.loads(line) for line in jsonl_path.read_text().splitlines() if line.strip()]
    groups = defaultdict(list)
    for row in rows:
        groups[(row["bench_tag"], row["M"])].append(row)

    print(f"Loaded {len(rows)} benchmark runs from {jsonl_path}\n")
    header = (
        f"{'Workload':28s} {'M':>2s} {'n':>2s} {'Mean (s)':>9s} {'Med (s)':>9s} "
        f"{'SD (s)':>7s} {'Min–Max (s)':>17s} {'CV%':>6s} {'Speedup':>8s} {'Eff%':>6s}"
    )
    print(header)
    print("-" * len(header))

    for tag in sorted({row["bench_tag"] for row in rows}):
        m1_mean = statistics.mean(r["total_s"] for r in groups[(tag, 1)])
        for m in (1, 2, 4):
            rs = groups[(tag, m)]
            vals = [r["total_s"] for r in rs]
            mean = statistics.mean(vals)
            med = statistics.median(vals)
            sd = statistics.stdev(vals)
            cv = 100.0 * sd / mean
            speedup = m1_mean / mean
            eff = 100.0 * speedup / m
            rng = f"{min(vals):.2f}–{max(vals):.2f}"
            print(
                f"{tag:28s} {m:2d} {len(vals):2d} {mean:9.2f} {med:9.2f} "
                f"{sd:7.2f} {rng:>17s} {cv:5.2f}% {speedup:7.2f}x {eff:5.1f}%"
            )


if __name__ == "__main__":
    main()
