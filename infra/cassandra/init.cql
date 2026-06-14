-- Traffic Monitoring keyspace, tables and seeded sensor metadata.
-- Applied with: make init  (cqlsh -f /init.cql)

CREATE KEYSPACE IF NOT EXISTS traffic
  WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1};

USE traffic;

-- Static description of every traffic sensor / intersection.
CREATE TABLE IF NOT EXISTS sensor_metadata (
    sensor_id   text PRIMARY KEY,
    name        text,
    lat         double,
    lon         double,
    road_type   text,
    speed_limit int,
    lanes       int
);

-- Windowed aggregates produced by Spark Structured Streaming.
-- Clustering DESC so "latest window per sensor" is a cheap LIMIT 1 read.
CREATE TABLE IF NOT EXISTS traffic_aggregates (
    sensor_id       text,
    window_start    timestamp,
    avg_speed       double,
    avg_vehicles    int,          -- average vehicles present in the window (not a sum)
    avg_occupancy   double,
    congestion_level text,
    PRIMARY KEY (sensor_id, window_start)
) WITH CLUSTERING ORDER BY (window_start DESC);

-- Real-time alerts (congestion / incidents) raised by the Spark job.
CREATE TABLE IF NOT EXISTS alerts (
    sensor_id  text,
    alert_ts   timestamp,
    alert_type text,
    severity   text,
    message    text,
    value      double,
    PRIMARY KEY (sensor_id, alert_ts)
) WITH CLUSTERING ORDER BY (alert_ts DESC);

-- AI predictions (congestion class + short-term speed) per window.
CREATE TABLE IF NOT EXISTS predictions (
    sensor_id            text,
    window_start         timestamp,
    predicted_congestion text,
    predicted_speed      double,
    PRIMARY KEY (sensor_id, window_start)
) WITH CLUSTERING ORDER BY (window_start DESC);

-- ---------------------------------------------------------------------------
-- Seed: 10 sensors placed at real intersections around Prishtina, Kosovo.
-- ---------------------------------------------------------------------------
INSERT INTO sensor_metadata (sensor_id, name, lat, lon, road_type, speed_limit, lanes) VALUES ('S01', 'Bill Clinton Blvd', 42.6519, 21.1490, 'arterial', 60, 3);
INSERT INTO sensor_metadata (sensor_id, name, lat, lon, road_type, speed_limit, lanes) VALUES ('S02', 'Mother Teresa Square', 42.6629, 21.1655, 'urban', 40, 2);
INSERT INTO sensor_metadata (sensor_id, name, lat, lon, road_type, speed_limit, lanes) VALUES ('S03', 'Garibaldi Street', 42.6601, 21.1620, 'urban', 40, 2);
INSERT INTO sensor_metadata (sensor_id, name, lat, lon, road_type, speed_limit, lanes) VALUES ('S04', 'Agim Ramadani Street', 42.6589, 21.1701, 'arterial', 50, 2);
INSERT INTO sensor_metadata (sensor_id, name, lat, lon, road_type, speed_limit, lanes) VALUES ('S05', 'Dardania Roundabout', 42.6471, 21.1572, 'roundabout', 40, 3);
INSERT INTO sensor_metadata (sensor_id, name, lat, lon, road_type, speed_limit, lanes) VALUES ('S06', 'Fehmi Agani Street', 42.6648, 21.1633, 'urban', 40, 2);
INSERT INTO sensor_metadata (sensor_id, name, lat, lon, road_type, speed_limit, lanes) VALUES ('S07', 'Pristina-Tirana Highway', 42.6385, 21.1402, 'highway', 80, 4);
INSERT INTO sensor_metadata (sensor_id, name, lat, lon, road_type, speed_limit, lanes) VALUES ('S08', 'Veternik Interchange', 42.6312, 21.1689, 'highway', 80, 4);
INSERT INTO sensor_metadata (sensor_id, name, lat, lon, road_type, speed_limit, lanes) VALUES ('S09', 'Arberia (Dragodan) Junction', 42.6705, 21.1538, 'arterial', 50, 3);
INSERT INTO sensor_metadata (sensor_id, name, lat, lon, road_type, speed_limit, lanes) VALUES ('S10', 'Lakrishte Junction', 42.6556, 21.1741, 'arterial', 50, 3);
