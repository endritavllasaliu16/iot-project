"""FastAPI dashboard for the traffic-monitoring system.

Serves a single-page UI (Leaflet map + Chart.js time-series + live alert feed)
and reads everything from Cassandra:

  GET  /                       -> the dashboard page
  GET  /api/sensor/{id}/series -> recent windows + latest prediction (for charts)
  WS   /ws                     -> pushes a live snapshot (map + alerts) every 2s
"""
from __future__ import annotations

import asyncio
import os
from datetime import datetime
from pathlib import Path

from cassandra.cluster import Cluster
from dotenv import load_dotenv
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import JSONResponse
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates
from starlette.requests import Request

load_dotenv()

BASE_DIR = Path(__file__).resolve().parent
CASSANDRA_HOST = os.getenv("CASSANDRA_HOST", "127.0.0.1")
CASSANDRA_PORT = int(os.getenv("CASSANDRA_PORT", "9042"))
KEYSPACE = os.getenv("CASSANDRA_KEYSPACE", "traffic")

app = FastAPI(title="Traffic Monitoring Dashboard")
app.mount("/static", StaticFiles(directory=BASE_DIR / "static"), name="static")
templates = Jinja2Templates(directory=BASE_DIR / "templates")

_session = None
_metadata: dict[str, dict] = {}


def get_session():
    """Lazily connect to Cassandra and cache sensor metadata."""
    global _session, _metadata
    if _session is not None:
        return _session
    cluster = Cluster([CASSANDRA_HOST], port=CASSANDRA_PORT)
    _session = cluster.connect(KEYSPACE)
    rows = _session.execute("SELECT sensor_id, name, lat, lon, road_type, speed_limit, lanes FROM sensor_metadata")
    _metadata = {
        r.sensor_id: {
            "sensor_id": r.sensor_id, "name": r.name, "lat": r.lat, "lon": r.lon,
            "road_type": r.road_type, "speed_limit": r.speed_limit, "lanes": r.lanes,
        }
        for r in rows
    }
    return _session


def _iso(ts) -> str | None:
    return ts.isoformat() if isinstance(ts, datetime) else None


def latest_snapshot() -> dict:
    """Latest aggregate per sensor + recent alerts + network-wide stats."""
    session = get_session()
    sensors, alerts = [], []
    speeds, vehicles, active_alerts = [], 0, 0

    for sid, meta in _metadata.items():
        agg = session.execute(
            "SELECT window_start, avg_speed, avg_vehicles, avg_occupancy, congestion_level "
            "FROM traffic_aggregates WHERE sensor_id=%s LIMIT 1", (sid,)
        ).one()
        entry = dict(meta)
        if agg:
            entry.update({
                "window_start": _iso(agg.window_start),
                "avg_speed": round(agg.avg_speed, 1),
                "vehicles": agg.avg_vehicles,  # avg vehicles present at this sensor
                "avg_occupancy": round(agg.avg_occupancy, 1),
                "congestion_level": agg.congestion_level,
            })
            speeds.append(agg.avg_speed)
            vehicles += agg.avg_vehicles or 0
        else:
            entry["congestion_level"] = "unknown"
        sensors.append(entry)

        for a in session.execute(
            "SELECT alert_ts, alert_type, severity, message, value "
            "FROM alerts WHERE sensor_id=%s LIMIT 3", (sid,)
        ):
            alerts.append({
                "sensor_id": sid, "name": meta["name"],
                "alert_ts": _iso(a.alert_ts), "alert_type": a.alert_type,
                "severity": a.severity, "message": a.message,
            })

    alerts.sort(key=lambda x: x["alert_ts"] or "", reverse=True)
    alerts = alerts[:15]
    active_alerts = len(alerts)

    return {
        "sensors": sensors,
        "alerts": alerts,
        "stats": {
            "sensor_count": len(sensors),
            "avg_network_speed": round(sum(speeds) / len(speeds), 1) if speeds else 0,
            "total_vehicles": vehicles,
            "active_alerts": active_alerts,
        },
    }


@app.get("/")
def index(request: Request):
    return templates.TemplateResponse("index.html", {"request": request})


@app.get("/api/sensor/{sensor_id}/series")
def sensor_series(sensor_id: str):
    session = get_session()
    rows = list(session.execute(
        "SELECT window_start, avg_speed, avg_vehicles, avg_occupancy, congestion_level "
        "FROM traffic_aggregates WHERE sensor_id=%s LIMIT 40", (sensor_id,)
    ))
    rows.reverse()  # oldest -> newest for the chart
    series = [{
        "window_start": _iso(r.window_start),
        "avg_speed": round(r.avg_speed, 1),
        "vehicles": r.avg_vehicles,
        "avg_occupancy": round(r.avg_occupancy, 1),
        "congestion_level": r.congestion_level,
    } for r in rows]

    pred = session.execute(
        "SELECT window_start, predicted_congestion, predicted_speed "
        "FROM predictions WHERE sensor_id=%s LIMIT 1", (sensor_id,)
    ).one()
    prediction = None
    if pred:
        prediction = {
            "window_start": _iso(pred.window_start),
            "predicted_congestion": pred.predicted_congestion,
            "predicted_speed": round(pred.predicted_speed, 1),
        }

    return JSONResponse({
        "sensor": _metadata.get(sensor_id, {"sensor_id": sensor_id}),
        "series": series,
        "prediction": prediction,
    })


@app.websocket("/ws")
async def ws(websocket: WebSocket):
    await websocket.accept()
    try:
        while True:
            snapshot = await asyncio.to_thread(latest_snapshot)
            await websocket.send_json(snapshot)
            await asyncio.sleep(2)
    except WebSocketDisconnect:
        pass
    except Exception:  # noqa: BLE001 — keep the socket close clean on any DB hiccup
        await websocket.close()
