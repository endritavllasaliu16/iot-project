"""Traffic sensor simulator -> Apache Kafka producer.

Since we have no physical sensors, this script simulates a fleet of road-side
traffic sensors and publishes their readings to a Kafka topic. Each reading is a
JSON message keyed by sensor_id:

    {
      "sensor_id": "S05",
      "ts": "2026-06-08T09:15:03.123456+00:00",
      "vehicle_count": 42,
      "avg_speed_kmh": 18.4,
      "occupancy_pct": 71.2,
      "vehicle_class_counts": {"car": 31, "truck": 4, "bus": 2, "motorcycle": 5},
      "sensor_status": "ONLINE",
      "simulation_scenario": "accident"
    }

The simulator models time-of-day (rush hour) patterns. Two ways to create
abnormal traffic for the live demo:
  * `--incidents` randomly injects accidents on random sensors, OR
  * `simulator/control.py` drops a command file that this process picks up, so
    you can trigger a scenario (accident / rush / clear) on a chosen sensor on
    demand during the presentation.

Run `python traffic_simulator.py --help` for options.
"""
from __future__ import annotations

import argparse
import glob
import json
import math
import os
import random
import signal
import sys
import time
from datetime import datetime, timezone

from confluent_kafka import Producer
from dotenv import load_dotenv

load_dotenv()

# Sensor fleet — must match infra/cassandra/init.cql so map coordinates line up.
# (sensor_id, name, road_type, speed_limit_kmh, lanes)
SENSORS = [
    ("S01", "Bill Clinton Blvd", "arterial", 60, 3),
    ("S02", "Mother Teresa Square", "urban", 40, 2),
    ("S03", "Garibaldi Street", "urban", 40, 2),
    ("S04", "Agim Ramadani Street", "arterial", 50, 2),
    ("S05", "Dardania Roundabout", "roundabout", 40, 3),
    ("S06", "Fehmi Agani Street", "urban", 40, 2),
    ("S07", "Pristina-Tirana Highway", "highway", 80, 4),
    ("S08", "Veternik Interchange", "highway", 80, 4),
    ("S09", "Arberia (Dragodan) Junction", "arterial", 50, 3),
    ("S10", "Lakrishte Junction", "arterial", 50, 3),
]

VEHICLE_MIX = {"car": 0.78, "truck": 0.08, "bus": 0.04, "motorcycle": 0.10}

SCENARIOS = ("normal", "rush", "accident", "clear")
DEFAULT_CONTROL_DIR = os.getenv("CONTROL_DIR", ".sim_control")

# Per-sensor "personality" so each road behaves independently and the map shows a
# natural, evolving mix of free/moderate/heavy/severe instead of all sensors moving
# together. Tuple = (busyness multiplier, oscillation period in seconds, phase).
SENSOR_PROFILE = {
    "S01": (1.0, 200, 0.0),
    "S02": (0.45, 240, 1.0),  # quiet streets — usually free/moderate
    "S03": (0.40, 180, 2.1),
    "S04": (0.8, 220, 3.0),
    "S05": (1.1, 160, 4.2),
    "S06": (0.5, 260, 5.0),
    "S07": (1.5, 300, 0.6),    # highways — heavy/severe at peak
    "S08": (1.6, 280, 1.7),
    "S09": (0.85, 210, 2.6),
    "S10": (0.7, 240, 3.6),
}


def time_of_day_load(now: datetime) -> float:
    """Return a 0..1 'demand' factor following a typical weekday traffic curve."""
    hour = now.hour + now.minute / 60.0
    morning = 0.9 * _bell(hour, center=8.0, width=1.5)
    evening = 1.0 * _bell(hour, center=17.5, width=2.0)
    daytime = 0.35 if 6 <= hour <= 22 else 0.08
    return min(1.0, daytime + morning + evening)


def _bell(x: float, center: float, width: float) -> float:
    return pow(2.718281828, -((x - center) ** 2) / (2 * width ** 2))


def make_reading(sensor, congestion: float, scenario: str) -> dict:
    """Build one reading from a 0..1 congestion level (accident is a special case)."""
    sensor_id, _name, _road_type, speed_limit, lanes = sensor

    if scenario == "accident":
        # A crash: traffic nearly stops regardless of the baseline level.
        speed = random.uniform(5, 15)
        occupancy = random.uniform(85, 100)
        c = 0.95
    else:
        c = min(1.0, max(0.0, congestion))
        speed = max(5.0, speed_limit * (1.0 - 0.7 * c) + random.uniform(-3, 3))
        occupancy = min(100.0, max(0.0, 10 + 85 * c + random.uniform(-5, 5)))

    base = lanes * (3 + 17 * c)
    vehicle_count = max(0, int(random.gauss(base, base * 0.2)))

    return {
        "sensor_id": sensor_id,
        "ts": datetime.now(timezone.utc).isoformat(),
        "vehicle_count": vehicle_count,
        "avg_speed_kmh": round(speed, 1),
        "occupancy_pct": round(occupancy, 1),
        "vehicle_class_counts": _split_by_class(vehicle_count),
        "sensor_status": "ONLINE",
        "simulation_scenario": scenario,
    }


def _split_by_class(total: int) -> dict:
    counts = {k: int(total * frac) for k, frac in VEHICLE_MIX.items()}
    counts["car"] += total - sum(counts.values())  # absorb rounding remainder
    return counts


def baseline_congestion(sid: str, demand: float, t: float, state: dict) -> float:
    """Smoothly drifting per-sensor congestion.

    Combines the shared time-of-day demand (scaled by each road's busyness) with an
    independent slow oscillation and a small random walk, so at any moment the
    sensors span different levels and each evolves on its own.
    """
    intensity, period, phase = SENSOR_PROFILE.get(sid, (1.0, 220, 0.0))
    osc = 0.5 + 0.5 * math.sin(2 * math.pi * t / period + phase)
    # Lower coefficients keep the median road at moderate, reserving severe for the
    # busy roads at peak so the map stays a mix rather than all-red.
    target = max(0.0, min(1.0, 0.42 * demand * intensity + 0.28 * osc + 0.03))
    prev = state.get(sid)
    cur = target if prev is None else prev + 0.2 * (target - prev) + random.gauss(0, 0.02)
    cur = max(0.0, min(1.0, cur))
    state[sid] = cur
    return cur


def read_control_commands(control_dir: str, valid_ids: set[str]) -> list[dict]:
    """Pick up and consume any command files written by control.py."""
    commands = []
    if not os.path.isdir(control_dir):
        return commands
    for path in sorted(glob.glob(os.path.join(control_dir, "*.json"))):
        try:
            with open(path) as fh:
                cmd = json.load(fh)
            os.remove(path)
        except (OSError, ValueError):
            continue
        if cmd.get("sensor_id") in valid_ids and cmd.get("scenario") in SCENARIOS:
            commands.append(cmd)
    return commands


def delivery_report(err, msg):
    if err is not None:
        sys.stderr.write(f"!! delivery failed for {msg.key()}: {err}\n")


def main():
    parser = argparse.ArgumentParser(description="Traffic sensor -> Kafka simulator")
    parser.add_argument("--sensors", type=int, default=int(os.getenv("SENSOR_COUNT", "10")),
                        help="number of sensors to simulate (max %d)" % len(SENSORS))
    parser.add_argument("--rate", type=float, default=float(os.getenv("EMIT_RATE", "1.0")),
                        help="readings per sensor per second")
    parser.add_argument("--incidents", action="store_true",
                        help="randomly inject traffic accidents")
    parser.add_argument("--duration", type=float, default=0,
                        help="stop after N seconds (0 = run forever)")
    parser.add_argument("--control-dir", default=DEFAULT_CONTROL_DIR,
                        help="directory watched for scenario commands from control.py")
    parser.add_argument("--bootstrap", default=os.getenv("KAFKA_BOOTSTRAP", "localhost:29092"))
    parser.add_argument("--topic", default=os.getenv("KAFKA_READINGS_TOPIC", "traffic-readings"))
    args = parser.parse_args()

    fleet = SENSORS[: max(1, min(args.sensors, len(SENSORS)))]
    valid_ids = {s[0] for s in fleet}
    interval = 1.0 / max(0.01, args.rate)
    os.makedirs(args.control_dir, exist_ok=True)

    producer = Producer({
        "bootstrap.servers": args.bootstrap,
        "linger.ms": 50,
        "compression.type": "lz4",
        "client.id": "traffic-simulator",
    })

    print(f">> Simulating {len(fleet)} sensors -> {args.bootstrap} topic '{args.topic}'")
    print(f">> Rate: {args.rate}/sensor/s | incidents: {args.incidents} | "
          f"control dir: {args.control_dir}/ | Ctrl-C to stop")

    running = {"go": True}
    signal.signal(signal.SIGINT, lambda *_: running.update(go=False))
    signal.signal(signal.SIGTERM, lambda *_: running.update(go=False))

    overrides: dict[str, tuple[str, float]] = {}  # sensor_id -> (scenario, end_time)
    cong_state: dict[str, float] = {}  # per-sensor drifting baseline congestion
    sent = 0
    started = time.time()
    last_stat = started

    while running["go"]:
        loop_start = time.time()
        now = datetime.now(timezone.utc)
        demand = time_of_day_load(now)

        # Apply any commands dropped by control.py.
        for cmd in read_control_commands(args.control_dir, valid_ids):
            overrides[cmd["sensor_id"]] = (cmd["scenario"], loop_start + float(cmd.get("duration", 60)))
            print(f"   >> control: {cmd['sensor_id']} -> {cmd['scenario']} "
                  f"for {cmd.get('duration', 60)}s")

        # Occasional, staggered random events on a single sensor (if enabled).
        if args.incidents and random.random() < 0.012:
            victim = random.choice(fleet)[0]
            sc = random.choice(["accident", "rush", "rush"])  # rush more common
            overrides[victim] = (sc, loop_start + random.uniform(30, 75))
            print(f"   !! random {sc} at {victim}")

        for sensor in fleet:
            sid = sensor[0]
            scenario = "normal"
            if sid in overrides and overrides[sid][1] > loop_start:
                scenario = overrides[sid][0]

            if scenario == "rush":
                cong = random.uniform(0.80, 0.97)
            elif scenario == "clear":
                cong = random.uniform(0.0, 0.15)
            elif scenario == "accident":
                cong = 0.95  # speed/occupancy handled inside make_reading
            else:  # normal: each sensor drifts on its own profile
                cong = baseline_congestion(sid, demand, loop_start, cong_state)

            reading = make_reading(sensor, cong, scenario)
            producer.produce(args.topic, key=sid, value=json.dumps(reading),
                             callback=delivery_report)
            sent += 1

        producer.poll(0)

        # Clear expired overrides.
        for sid in [s for s, (_, end) in overrides.items() if end <= loop_start]:
            del overrides[sid]

        if loop_start - last_stat >= 5:
            rate = sent / (loop_start - started)
            active = {s: ov[0] for s, ov in overrides.items()}
            print(f"   sent={sent} avg_throughput={rate:.0f} msg/s demand={demand:.2f} "
                  f"active_scenarios={active or '-'}")
            last_stat = loop_start

        if args.duration and (loop_start - started) >= args.duration:
            break

        time.sleep(max(0, interval - (time.time() - loop_start)))

    print("\n>> Flushing...")
    producer.flush(10)
    print(f">> Done. Total messages sent: {sent}")


if __name__ == "__main__":
    main()
