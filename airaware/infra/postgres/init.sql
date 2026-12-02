-- Runs once when the Postgres volume is first created.
CREATE SCHEMA IF NOT EXISTS raw;        -- landed data, written by Python
CREATE SCHEMA IF NOT EXISTS analytics;  -- dbt output (Day 4)

-- Readings from the Kafka consumer (Day 2). One row per sensor per reading time.
CREATE TABLE IF NOT EXISTS raw.stream_readings (
    location_id   INTEGER       NOT NULL,
    sensor_id     INTEGER       NOT NULL,
    city          TEXT          NOT NULL,
    parameter     TEXT          NOT NULL,
    unit          TEXT          NOT NULL,
    value         DOUBLE PRECISION,
    measured_at   TIMESTAMPTZ   NOT NULL,
    ingested_at   TIMESTAMPTZ   NOT NULL DEFAULT now(),
    kafka_offset  BIGINT,
    PRIMARY KEY (sensor_id, measured_at)
);

-- Readings from the OpenAQ S3 archive backfill (Day 3).
CREATE TABLE IF NOT EXISTS raw.archive_readings (
    location_id   INTEGER       NOT NULL,
    sensor_id     INTEGER       NOT NULL,
    location_name TEXT,
    parameter     TEXT          NOT NULL,
    unit          TEXT          NOT NULL,
    value         DOUBLE PRECISION,
    measured_at   TIMESTAMPTZ   NOT NULL,
    lat           DOUBLE PRECISION,
    lon           DOUBLE PRECISION,
    source_file   TEXT,
    loaded_at     TIMESTAMPTZ   NOT NULL DEFAULT now(),
    PRIMARY KEY (sensor_id, measured_at)
);

-- Station list produced by ingestion/discover_stations.py.
CREATE TABLE IF NOT EXISTS raw.stations (
    location_id   INTEGER PRIMARY KEY,
    name          TEXT,
    city          TEXT NOT NULL,
    lat           DOUBLE PRECISION,
    lon           DOUBLE PRECISION,
    parameters    TEXT[],
    last_seen     TIMESTAMPTZ
);
