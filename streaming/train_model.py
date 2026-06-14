"""Train the AI models used by the streaming job (advanced/bonus component).

We synthesize a realistic week of per-sensor traffic windows (following the same
rush-hour demand curve as the live simulator), then learn to predict the **next**
window from the current one:

    features (now)  ->  congestion_level (next window)   [classification]
    features (now)  ->  avg_speed        (next window)   [regression]

Artifacts are saved to ml/model.pkl and loaded by streaming/traffic_stream.py.
"""
from __future__ import annotations

import os
import random
import sys

import joblib
import numpy as np
from sklearn.ensemble import RandomForestClassifier, RandomForestRegressor
from sklearn.metrics import accuracy_score, r2_score
from sklearn.model_selection import train_test_split

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from ml_common import (  # noqa: E402
    FEATURE_COLS,
    SENSORS,
    classify_congestion,
    demand_at,
)

OUTPUT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "ml", "model.pkl")
STEP_SECONDS = 30          # window cadence
DAYS = 7                   # how much history to synthesize
random.seed(42)
np.random.seed(42)


def simulate_window(speed_limit: int, lanes: int, hour: float, incident: bool):
    """Produce one window's (avg_speed, total_vehicles, occupancy) like the live feed."""
    if incident:
        speed = random.uniform(5, 15)
        occupancy = random.uniform(85, 100)
        congestion = 0.95
    else:
        congestion = min(1.0, max(0.0, demand_at(hour) + random.uniform(-0.15, 0.15)))
        speed = max(5.0, speed_limit * (1.0 - 0.7 * congestion) + random.uniform(-4, 4))
        occupancy = min(100.0, max(0.0, 10 + 85 * congestion + random.uniform(-5, 5)))
    # Instantaneous vehicles present in the sensor's detection zone (matches the
    # live simulator); the streaming job averages this over the window.
    base = lanes * (3 + 17 * congestion)
    vehicles = max(0, int(np.random.normal(base, base * 0.2)))
    return round(speed, 1), vehicles, round(occupancy, 1)


def build_dataset():
    X, y_cls, y_speed = [], [], []
    steps_per_day = int(24 * 3600 / STEP_SECONDS)
    for sid, _name, _road, speed_limit, lanes in SENSORS:
        prev = None
        for d in range(DAYS):
            for step in range(steps_per_day):
                seconds = step * STEP_SECONDS
                hour = (seconds / 3600.0) % 24
                incident = random.random() < 0.01
                speed, total, occ = simulate_window(speed_limit, lanes, hour, incident)
                if prev is not None:
                    p_hour, p_total, p_occ, p_speed = prev
                    # features at time t -> label at time t+1
                    X.append([p_hour, p_total, p_occ, p_speed, speed_limit, lanes])
                    y_cls.append(classify_congestion(speed, occ, speed_limit))
                    y_speed.append(speed)
                prev = (hour, total, occ, speed)
    return np.array(X, dtype=float), np.array(y_cls), np.array(y_speed, dtype=float)


def main():
    print(">> Synthesizing training data...")
    X, y_cls, y_speed = build_dataset()
    print(f"   dataset: {X.shape[0]} samples, {X.shape[1]} features ({', '.join(FEATURE_COLS)})")

    Xtr, Xte, ytr_c, yte_c, ytr_s, yte_s = train_test_split(
        X, y_cls, y_speed, test_size=0.2, random_state=42
    )

    print(">> Training congestion classifier (RandomForest)...")
    clf = RandomForestClassifier(n_estimators=120, max_depth=14, n_jobs=-1, random_state=42)
    clf.fit(Xtr, ytr_c)
    acc = accuracy_score(yte_c, clf.predict(Xte))
    print(f"   classifier accuracy: {acc:.3f}")

    print(">> Training speed regressor (RandomForest)...")
    reg = RandomForestRegressor(n_estimators=120, max_depth=16, n_jobs=-1, random_state=42)
    reg.fit(Xtr, ytr_s)
    r2 = r2_score(yte_s, reg.predict(Xte))
    print(f"   regressor R^2: {r2:.3f}")

    os.makedirs(os.path.dirname(OUTPUT), exist_ok=True)
    joblib.dump(
        {"clf": clf, "reg": reg, "features": FEATURE_COLS,
         "metrics": {"accuracy": float(acc), "r2": float(r2)}},
        OUTPUT,
    )
    print(f">> Saved model -> {os.path.normpath(OUTPUT)}")


if __name__ == "__main__":
    main()
