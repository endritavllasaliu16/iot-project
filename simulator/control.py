"""Trigger a traffic scenario on a running simulator (for the live demo).

The simulator watches a control directory; this CLI drops a one-shot command
file there. Example:

    python simulator/control.py --sensor S03 --scenario accident --duration 90

Scenarios: normal | rush | accident | clear
"""
from __future__ import annotations

import argparse
import json
import os
import time
import uuid

SCENARIOS = ("normal", "rush", "accident", "clear")
DEFAULT_CONTROL_DIR = os.getenv("CONTROL_DIR", ".sim_control")


def main():
    parser = argparse.ArgumentParser(description="Trigger a scenario on the running simulator")
    parser.add_argument("--sensor", required=True, help="sensor id, e.g. S03")
    parser.add_argument("--scenario", required=True, choices=SCENARIOS)
    parser.add_argument("--duration", type=float, default=90, help="seconds the scenario lasts")
    parser.add_argument("--control-dir", default=DEFAULT_CONTROL_DIR)
    args = parser.parse_args()

    os.makedirs(args.control_dir, exist_ok=True)
    cmd = {
        "sensor_id": args.sensor,
        "scenario": args.scenario,
        "duration": args.duration,
        "issued_at": time.time(),
    }
    path = os.path.join(args.control_dir, f"cmd-{uuid.uuid4().hex[:8]}.json")
    with open(path, "w") as fh:
        json.dump(cmd, fh)

    print(f">> Sent: {args.sensor} -> {args.scenario} for {args.duration}s ({path})")
    print("   (make sure the simulator is running so it can pick this up)")


if __name__ == "__main__":
    main()
