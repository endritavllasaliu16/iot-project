"""Shared definitions used by both the trainer and the streaming job.

Keeping the sensor fleet, the feature list and the congestion rule in one place
guarantees the model is trained on exactly the features the Spark job feeds it.
"""
from __future__ import annotations

import math

# Sensor fleet — must match simulator/traffic_simulator.py and init.cql.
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

# sensor_id -> {"name", "speed_limit", "lanes"}
SENSOR_META = {
    s[0]: {"name": s[1], "road_type": s[2], "speed_limit": s[3], "lanes": s[4]}
    for s in SENSORS
}

# Order matters: the streaming job builds feature vectors in exactly this order.
FEATURE_COLS = ["hour", "avg_vehicles", "avg_occupancy", "avg_speed", "speed_limit", "lanes"]

CONGESTION_LEVELS = ["free", "moderate", "heavy", "severe"]


def classify_congestion(avg_speed: float, occupancy: float, speed_limit: float) -> str:
    """Canonical congestion rule, shared by training labels and live processing."""
    ratio = avg_speed / speed_limit if speed_limit else 0.0
    if occupancy < 30 and ratio > 0.7:
        return "free"
    if occupancy < 55 and ratio > 0.5:
        return "moderate"
    if occupancy < 80 and ratio > 0.3:
        return "heavy"
    return "severe"


def demand_at(hour: float) -> float:
    """0..1 traffic demand for a given hour-of-day (weekday curve).

    Used only to synthesize training data; the live simulator has its own copy.
    """
    morning = 0.9 * math.exp(-((hour - 8.0) ** 2) / (2 * 1.5 ** 2))
    evening = 1.0 * math.exp(-((hour - 17.5) ** 2) / (2 * 2.0 ** 2))
    daytime = 0.35 if 6 <= hour <= 22 else 0.08
    return min(1.0, daytime + morning + evening)
