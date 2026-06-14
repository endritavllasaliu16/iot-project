"""Render a chart from the most recent benchmark CSV.

Produces benchmark/results/benchmark_<timestamp>.png with throughput (bars) and
p95 batch latency (line) per load level. Uses only real measured values.
"""
from __future__ import annotations

import csv
import glob
import os
import sys

import matplotlib

matplotlib.use("Agg")  # headless
import matplotlib.pyplot as plt  # noqa: E402

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
RESULTS_DIR = os.path.join(ROOT, "benchmark", "results")


def latest_csv() -> str | None:
    files = sorted(glob.glob(os.path.join(RESULTS_DIR, "benchmark_*.csv")))
    return files[-1] if files else None


def main():
    csv_path = latest_csv()
    if not csv_path:
        print("!! No benchmark CSV found. Run `python benchmark/load_test.py` first.")
        sys.exit(1)

    with open(csv_path) as fh:
        rows = list(csv.DictReader(fh))

    levels = [r["level"] for r in rows]
    throughput = [float(r["avg_processed_rows_per_sec"]) for r in rows]
    p95 = [float(r["p95_batch_latency_ms"]) for r in rows]

    fig, ax1 = plt.subplots(figsize=(8, 5))
    x = range(len(levels))
    bars = ax1.bar(x, throughput, color="#4da3ff", alpha=0.85, label="Throughput (rows/s)")
    ax1.set_xlabel("Load level")
    ax1.set_ylabel("Throughput (processed rows/s)", color="#1f6fbf")
    ax1.set_xticks(list(x))
    ax1.set_xticklabels([f"{r['level']}\n(~{r['target_msg_per_sec']} msg/s)" for r in rows])
    for b, v in zip(bars, throughput):
        ax1.text(b.get_x() + b.get_width() / 2, v, f"{v:.0f}", ha="center", va="bottom", fontsize=9)

    ax2 = ax1.twinx()
    ax2.plot(x, p95, color="#e74c3c", marker="o", linewidth=2, label="p95 batch latency (ms)")
    ax2.set_ylabel("p95 batch latency (ms)", color="#c0392b")
    for xi, v in zip(x, p95):
        ax2.text(xi, v, f"{v:.0f}", ha="left", va="bottom", color="#c0392b", fontsize=9)

    plt.title("Traffic pipeline — throughput vs. latency under load")
    fig.tight_layout()

    out_png = csv_path.replace(".csv", ".png")
    fig.savefig(out_png, dpi=120)
    print(f">> Chart written to {os.path.relpath(out_png, ROOT)}")


if __name__ == "__main__":
    main()
