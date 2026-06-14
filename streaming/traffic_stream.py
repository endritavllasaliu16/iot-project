"""Apache Spark Structured Streaming job for traffic monitoring.

Pipeline (one micro-batch every 10s):

    Kafka(traffic-readings)
      -> parse JSON + validate/filter bad rows
      -> sliding-window aggregation per sensor (60s window, 30s slide, watermarked)
      -> derive congestion level
      -> [AI]      predict next-window congestion + speed   (scikit-learn)
      -> [ALERTS]  raise congestion/incident alerts
      -> store everything in Cassandra via the spark-cassandra-connector
      -> publish alerts to Kafka(traffic-alerts)

Submit it with `make stream`.
"""
from __future__ import annotations

import os
import sys

from pyspark.sql import SparkSession
from pyspark.sql.functions import avg as savg
from pyspark.sql.functions import col, from_json, sum as ssum, to_timestamp, window
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    MapType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from ml_common import SENSOR_META, classify_congestion  # noqa: E402

# --- Config (overridable via env; defaults are the in-cluster service names) ---
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
READINGS_TOPIC = os.getenv("KAFKA_READINGS_TOPIC", "traffic-readings")
ALERTS_TOPIC = os.getenv("KAFKA_ALERTS_TOPIC", "traffic-alerts")
KEYSPACE = os.getenv("CASSANDRA_KEYSPACE", "traffic")
CHECKPOINT = os.getenv("CHECKPOINT_DIR", "/app/checkpoints/traffic")
MODEL_PATH = os.getenv("MODEL_PATH", "/app/ml/model.pkl")

# Incoming sensor reading schema.
READING_SCHEMA = StructType([
    StructField("sensor_id", StringType()),
    StructField("ts", StringType()),
    StructField("vehicle_count", IntegerType()),
    StructField("avg_speed_kmh", DoubleType()),
    StructField("occupancy_pct", DoubleType()),
    StructField("vehicle_class_counts", MapType(StringType(), IntegerType())),
])

# Output schemas (column names match the Cassandra tables exactly).
AGG_SCHEMA = StructType([
    StructField("sensor_id", StringType()),
    StructField("window_start", TimestampType()),
    StructField("avg_speed", DoubleType()),
    StructField("avg_vehicles", IntegerType()),
    StructField("avg_occupancy", DoubleType()),
    StructField("congestion_level", StringType()),
])
PRED_SCHEMA = StructType([
    StructField("sensor_id", StringType()),
    StructField("window_start", TimestampType()),
    StructField("predicted_congestion", StringType()),
    StructField("predicted_speed", DoubleType()),
])
ALERT_SCHEMA = StructType([
    StructField("sensor_id", StringType()),
    StructField("alert_ts", TimestampType()),
    StructField("alert_type", StringType()),
    StructField("severity", StringType()),
    StructField("message", StringType()),
    StructField("value", DoubleType()),
])

# --- Load the trained ML model once (advanced/bonus component) ---
MODEL = None
try:
    import joblib
    MODEL = joblib.load(MODEL_PATH)
    print(f">> Loaded ML model from {MODEL_PATH} "
          f"(accuracy={MODEL.get('metrics', {}).get('accuracy', '?')})")
except Exception as exc:  # noqa: BLE001
    print(f"!! ML model not available ({exc}); predictions will be skipped. "
          f"Run `make train` to enable them.")


# --- Performance metrics: append each micro-batch's progress to a JSONL file
#     (mounted to ./benchmark/metrics.jsonl) so the benchmark can analyse it. ---
METRICS_FILE = os.getenv("METRICS_FILE", "/app/benchmark/metrics.jsonl")
try:
    from pyspark.sql.streaming.listener import StreamingQueryListener

    class _MetricsListener(StreamingQueryListener):
        def onQueryStarted(self, event):
            pass

        def onQueryProgress(self, event):
            try:
                prog = event.progress
                line = prog.json() if callable(getattr(prog, "json", None)) else prog.json
                os.makedirs(os.path.dirname(METRICS_FILE), exist_ok=True)
                with open(METRICS_FILE, "a") as fh:
                    fh.write(line + "\n")
            except Exception:  # noqa: BLE001 — metrics must never break the stream
                pass

        def onQueryIdle(self, event):
            pass

        def onQueryTerminated(self, event):
            pass

    _LISTENER = _MetricsListener()
except Exception:  # noqa: BLE001
    _LISTENER = None


def _to_cassandra(df, table: str):
    (df.write.format("org.apache.spark.sql.cassandra")
       .mode("append")
       .options(table=table, keyspace=KEYSPACE)
       .save())


def process_batch(batch_df, epoch_id: int):
    """Enrich one window-aggregated micro-batch, then persist + alert."""
    rows = batch_df.collect()  # small: at most (#sensors * #open windows)
    if not rows:
        return
    spark = batch_df.sparkSession

    agg_rows, pred_rows, alert_rows = [], [], []
    features = []  # for ML inference, in FEATURE_COLS order

    for r in rows:
        sid = r["sensor_id"]
        meta = SENSOR_META.get(sid, {"name": sid, "speed_limit": 50, "lanes": 2})
        ws = r["window_start"]
        avg_speed = float(r["avg_speed"])
        avg_veh = int(r["avg_vehicles"])
        avg_occ = float(r["avg_occupancy"])
        level = classify_congestion(avg_speed, avg_occ, meta["speed_limit"])

        agg_rows.append((sid, ws, avg_speed, avg_veh, avg_occ, level))
        hour = ws.hour + ws.minute / 60.0
        features.append([hour, avg_veh, avg_occ, avg_speed, meta["speed_limit"], meta["lanes"]])

        # --- Alerting rules ---
        if avg_speed < 0.2 * meta["speed_limit"] and avg_occ > 85:
            alert_rows.append((sid, ws, "incident", "critical",
                               f"{meta['name']}: possible incident — {avg_speed:.0f} km/h, "
                               f"occupancy {avg_occ:.0f}%", avg_speed))
        elif level == "severe":
            alert_rows.append((sid, ws, "congestion", "high",
                               f"{meta['name']}: severe congestion — {avg_speed:.0f} km/h, "
                               f"occupancy {avg_occ:.0f}%", avg_speed))

    # --- AI predictions (next-window congestion + speed) ---
    if MODEL is not None and features:
        cls = MODEL["clf"].predict(features)
        spd = MODEL["reg"].predict(features)
        for (sid, ws, *_), c, s in zip(agg_rows, cls, spd):
            pred_rows.append((sid, ws, str(c), float(s)))

    # --- Persist to Cassandra via the connector ---
    _to_cassandra(spark.createDataFrame(agg_rows, AGG_SCHEMA), "traffic_aggregates")
    if pred_rows:
        _to_cassandra(spark.createDataFrame(pred_rows, PRED_SCHEMA), "predictions")
    if alert_rows:
        alerts_df = spark.createDataFrame(alert_rows, ALERT_SCHEMA)
        _to_cassandra(alerts_df, "alerts")
        # Also publish alerts to a Kafka topic (so other consumers can react).
        (alerts_df.selectExpr("CAST(sensor_id AS STRING) AS key", "to_json(struct(*)) AS value")
                  .write.format("kafka")
                  .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
                  .option("topic", ALERTS_TOPIC)
                  .save())

    print(f"[batch {epoch_id}] windows={len(agg_rows)} "
          f"predictions={len(pred_rows)} alerts={len(alert_rows)}")


def main():
    spark = (SparkSession.builder
             .appName("traffic-monitoring")
             .config("spark.sql.session.timeZone", "UTC")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    if _LISTENER is not None:
        try:
            spark.streams.addListener(_LISTENER)
            print(f">> Metrics listener active -> {METRICS_FILE}")
        except Exception as exc:  # noqa: BLE001
            print(f"!! could not register metrics listener: {exc}")

    # 1. Read the raw sensor stream from Kafka.
    raw = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
           .option("subscribe", READINGS_TOPIC)
           .option("startingOffsets", "latest")
           .load())

    # 2. Parse JSON payloads.
    parsed = (raw.select(from_json(col("value").cast("string"), READING_SCHEMA).alias("d"))
                 .select("d.*")
                 .withColumn("event_time", to_timestamp(col("ts"))))

    # 3. Validate & filter out malformed / impossible readings.
    clean = parsed.filter(
        col("sensor_id").isNotNull() &
        col("event_time").isNotNull() &
        (col("avg_speed_kmh") >= 0) & (col("avg_speed_kmh") <= 300) &
        (col("occupancy_pct") >= 0) & (col("occupancy_pct") <= 100) &
        (col("vehicle_count") >= 0)
    )

    # 4. Sliding-window aggregation per sensor (60s window, 30s slide).
    agg = (clean
           .withWatermark("event_time", "2 minutes")
           .groupBy(window(col("event_time"), "60 seconds", "30 seconds"), col("sensor_id"))
           .agg(savg("avg_speed_kmh").alias("avg_speed"),
                savg("vehicle_count").cast("int").alias("avg_vehicles"),
                savg("occupancy_pct").alias("avg_occupancy"))
           .select(col("sensor_id"),
                   col("window.start").alias("window_start"),
                   col("avg_speed"), col("avg_vehicles"), col("avg_occupancy")))

    # 5. For each micro-batch: derive congestion, predict, alert, store.
    query = (agg.writeStream
                .outputMode("update")
                .foreachBatch(process_batch)
                .option("checkpointLocation", CHECKPOINT)
                .trigger(processingTime="10 seconds")
                .start())

    print(">> Streaming started. Spark UI: http://localhost:4040")
    query.awaitTermination()


if __name__ == "__main__":
    main()
