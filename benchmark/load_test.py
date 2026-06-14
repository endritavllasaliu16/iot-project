"""Performance benchmark for the traffic-monitoring pipeline.

Drives the simulator at increasing load levels and measures how the Spark
streaming job copes, using the per-batch metrics the job writes to
benchmark/metrics.jsonl (via its StreamingQueryListener).

Prerequisites: infrastructure and the Spark job must already be running:

    make up && make init && make train
    make stream          # in another terminal (leave running)
    make benchmark       # runs this script, then plot_results.py

Results are written to benchmark/results/benchmark_<timestamp>.csv
"""
from __future__ import annotations

import csv
import json
import os
import statistics
import subprocess
import sys
import time
from datetime import datetime, timezone

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
METRICS_FILE = os.path.join(ROOT, "benchmark", "metrics.jsonl")
RESULTS_DIR = os.path.join(ROOT, "benchmark", "results")
SIMULATOR = os.path.join(ROOT, "simulator", "traffic_simulator.py")
SENSORS = 10

# (name, per-sensor rate, duration seconds)  ->  approx msg/s = SENSORS * rate
LEVELS = [
    ("low", 1.0, 40),
    ("medium", 10.0, 40),
    ("high", 40.0, 40),
]
SETTLE_SECONDS = 10  # let the last micro-batches finish after the simulator stops


def parse_progress_ts(ts: str) -> float:
    """Spark progress timestamp (ISO8601 'Z') -> epoch seconds."""
    return datetime.fromisoformat(ts.replace("Z", "+00:00")).timestamp()


def percentile(values, pct: float) -> float:
    if not values:
        return 0.0
    s = sorted(values)
    k = max(0, min(len(s) - 1, int(round((pct / 100.0) * (len(s) - 1)))))
    return s[k]


def read_metrics_between(t0: float, t1: float) -> list[dict]:
    """Return progress records whose timestamp falls in [t0, t1]."""
    if not os.path.exists(METRICS_FILE):
        return []
    out = []
    with open(METRICS_FILE) as fh:
        for line in fh:
            line = line.strip()
            if not line:
                continue
            try:
                p = json.loads(line)
                ts = parse_progress_ts(p["timestamp"])
            except (ValueError, KeyError):
                continue
            if t0 <= ts <= t1:
                out.append(p)
    return out


def run_level(name: str, rate: float, duration: int) -> dict:
    print(f"\n=== Level '{name}': {SENSORS} sensors @ {rate}/s "
          f"(~{int(SENSORS * rate)} msg/s) for {duration}s ===")
    t0 = time.time()
    proc = subprocess.run(
        [sys.executable, SIMULATOR, "--rate", str(rate),
         "--duration", str(duration), "--sensors", str(SENSORS)],
        cwd=ROOT, capture_output=True, text=True,
    )
    print(f"   waiting {SETTLE_SECONDS}s for final batches to drain...")
    time.sleep(SETTLE_SECONDS)
    t1 = time.time()

    produced = 0
    for ln in proc.stdout.splitlines():
        if "Total messages sent" in ln:
            produced = int(ln.split(":")[-1].strip())

    records = read_metrics_between(t0, t1)
    active = [r for r in records if r.get("numInputRows", 0) > 0]
    input_rows = sum(r.get("numInputRows", 0) for r in active)
    proc_rps = [r["processedRowsPerSecond"] for r in active
                if isinstance(r.get("processedRowsPerSecond"), (int, float))]
    latencies = [r["durationMs"]["triggerExecution"] for r in active
                 if isinstance(r.get("durationMs"), dict)
                 and "triggerExecution" in r["durationMs"]]

    row = {
        "level": name,
        "target_msg_per_sec": round(SENSORS * rate, 1),
        "duration_s": duration,
        "produced": produced,
        "produced_per_sec": round(produced / duration, 1) if duration else 0,
        "spark_batches": len(active),
        "input_rows_processed": input_rows,
        "avg_processed_rows_per_sec": round(statistics.mean(proc_rps), 1) if proc_rps else 0,
        "avg_batch_latency_ms": round(statistics.mean(latencies), 1) if latencies else 0,
        "p95_batch_latency_ms": round(percentile(latencies, 95), 1),
        "max_batch_latency_ms": round(max(latencies), 1) if latencies else 0,
    }
    print(f"   produced={row['produced']} processed_rows={row['input_rows_processed']} "
          f"throughput={row['avg_processed_rows_per_sec']} rows/s "
          f"avg_latency={row['avg_batch_latency_ms']}ms p95={row['p95_batch_latency_ms']}ms")
    return row


def main():
    if not os.path.exists(METRICS_FILE):
        print("!! benchmark/metrics.jsonl not found.")
        print("   Start the pipeline first:  make up && make init && make train, "
              "then `make stream` in another terminal.")
        sys.exit(1)

    os.makedirs(RESULTS_DIR, exist_ok=True)
    rows = [run_level(*lvl) for lvl in LEVELS]

    stamp = datetime.now(timezone.utc).strftime("%Y%m%d-%H%M%S")
    out_csv = os.path.join(RESULTS_DIR, f"benchmark_{stamp}.csv")
    with open(out_csv, "w", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=list(rows[0].keys()))
        writer.writeheader()
        writer.writerows(rows)

    print(f"\n>> Results written to {os.path.relpath(out_csv, ROOT)}")
    print(">> Run `python benchmark/plot_results.py` (or `make benchmark`) for the chart.")


if __name__ == "__main__":
    main()
