# Traffic Monitoring — Real-Time IoT System

A complete IoT pipeline for **traffic monitoring**, built for the *Internet of Things*
course (Project 2 — *Building an IoT System*, University of Prishtina).

```ini
 Sensor Simulator ──▶ Apache Kafka ──▶ Apache Spark ──▶ Apache Cassandra ──▶ Web Dashboard
   (Python)            (KRaft)         Structured        (time-series)        (FastAPI +
                                       Streaming                                Leaflet + Chart.js)
```

It collects simulated traffic-sensor data, streams it through Kafka, processes it in
real time with Spark Structured Streaming (windowed aggregation, validation, filtering),
stores results in Cassandra, and visualizes everything on a live web dashboard.

### Advanced components (exam-exemption bonus)

- **AI** — a scikit-learn model predicts congestion level and short-term speed.
- **Alerting** — real-time congestion/incident alerts (Cassandra + a Kafka `traffic-alerts` topic).
- **Performance analysis** — configurable load + Spark UI metrics (see `docs/REPORT.md`).

---

## Requirements

- Docker Desktop (running) + Docker Compose
- Python 3.10+
- ~4 GB free RAM for the containers

No Java/Kafka/Spark/Cassandra installation needed — they all run in Docker.

## Quick start

```bash
# 1. Install host-side Python deps (simulator, dashboard, training)
make venv

# 2. Start Kafka + Cassandra + Spark (first run builds the Spark image, ~few min)
make up

# 3. Create the Cassandra schema + seed sensor metadata
make init

# 4. Train the ML model (-> ml/model.pkl)
make train
```

Then open **three terminals**:

```bash
make stream      # Terminal A — Spark reads Kafka, processes, writes Cassandra
make simulate    # Terminal B — sensors emit data into Kafka
make dashboard   # Terminal C — open http://localhost:8000
```

`make demo` runs steps 2–4 in one go and prints the three commands above — use it on
defense day.

## Live demo checklist (what to show)

1. `make ps` → all services healthy.
2. `make consume` → raw sensor messages flowing through Kafka.
3. Spark UI at <http://localhost:4040> → micro-batch throughput/latency.
4. Dashboard at <http://localhost:8000> → map markers change color, charts move live.
5. `make simulate -- --incidents` → an **alert** pops up on the dashboard within seconds.
6. `make cqlsh` → `SELECT * FROM traffic.traffic_aggregates LIMIT 5;` returns fresh rows.

## Useful commands

| Command | Purpose |
|---|---|
| `make help` | List all targets |
| `make trigger SENSOR=S03 SCENARIO=accident` | Fire a live scenario (`rush`/`accident`/`clear`) on a sensor |
| `make benchmark` | Run the performance load test → CSV + chart in `benchmark/results/` |
| `make logs` | Tail container logs |
| `make cqlsh` | Open a Cassandra shell |
| `make down` | Stop services (keeps data) |
| `make clean` | Stop + wipe data and checkpoints |

For the live defense, follow the step-by-step script in [docs/DEMO.md](docs/DEMO.md).

## Simulator options

```bash
.venv/bin/python simulator/traffic_simulator.py --help
#  --sensors N     number of sensors (default from .env)
#  --rate R        readings per sensor per second
#  --incidents     randomly inject traffic incidents (for the alert demo)
#  --duration S    stop after S seconds (default: run forever)
```

## Project layout

```hs
docker-compose.yml      Kafka (KRaft) + Cassandra + Spark
infra/cassandra/        schema + seeded sensor metadata
infra/spark/            custom Spark image (connector jars pre-warmed)
simulator/              Kafka producer that simulates traffic sensors
streaming/              PySpark job + ML training script
dashboard/              FastAPI app (map, charts, alert feed)
docs/REPORT.md          final report (assignment deliverable)
```
