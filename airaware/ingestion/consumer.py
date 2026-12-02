"""Day 2: read readings from Kafka, land them in S3 (Parquet) and Postgres (raw.stream_readings).

Micro-batches: a batch is flushed when it holds --batch-size messages (default 500) or
--max-wait seconds (default 30) have passed since its first message. For each batch:
  1. one Parquet file  s3://{bucket}/raw/stream/date=YYYY-MM-DD/part-<utc-ts>-<first-offset>.parquet
  2. rows inserted into raw.stream_readings (ON CONFLICT (sensor_id, measured_at) DO NOTHING)
  3. Kafka offsets committed, only after 1 and 2 succeeded.
A crash between 1/2 and 3 replays the batch on restart: at-least-once delivery. The Postgres
primary key makes the replay harmless; S3 may get a second file, which dbt de-duplicates.

Usage (from airaware/):
    python -m ingestion.consumer                 # run until Ctrl+C
    python -m ingestion.consumer --exit-when-idle 60   # stop after 60 s with no messages (tests)
"""
from __future__ import annotations

import argparse
import io
import json
import logging
import signal
import time
from datetime import datetime, timezone
from typing import Any, Iterable

import pyarrow as pa
import pyarrow.parquet as pq

from ingestion.settings import Settings, get_settings, s3_client

log = logging.getLogger("consumer")

GROUP_ID = "airaware-consumer"

SCHEMA = pa.schema([
    ("location_id", pa.int32()),
    ("sensor_id", pa.int32()),
    ("city", pa.string()),
    ("parameter", pa.string()),
    ("unit", pa.string()),
    ("value", pa.float64()),
    ("measured_at", pa.timestamp("us", tz="UTC")),
    ("source", pa.string()),
    ("kafka_partition", pa.int32()),
    ("kafka_offset", pa.int64()),
    ("ingested_at", pa.timestamp("us", tz="UTC")),
])

INSERT_SQL = """
INSERT INTO raw.stream_readings
    (location_id, sensor_id, city, parameter, unit, value, measured_at, ingested_at, kafka_offset)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
ON CONFLICT (sensor_id, measured_at) DO NOTHING
"""


def _parse_ts(value: str) -> datetime:
    dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)


def parse_records(raw: Iterable[tuple[int, int, bytes]], ingested_at: datetime) -> tuple[list[dict[str, Any]], int]:
    """(partition, offset, value bytes) -> clean records. Returns (records, number skipped).
    Malformed messages are logged and skipped so one bad message cannot block the partition."""
    records, skipped = [], 0
    for partition, offset, value in raw:
        try:
            m = json.loads(value)
            records.append({
                "location_id": int(m["location_id"]),
                "sensor_id": int(m["sensor_id"]),
                "city": str(m["city"]),
                "parameter": str(m["parameter"]),
                "unit": str(m.get("unit") or ""),
                "value": None if m.get("value") is None else float(m["value"]),
                "measured_at": _parse_ts(m["measured_at"]),
                "source": str(m.get("source") or ""),
                "kafka_partition": int(partition),
                "kafka_offset": int(offset),
                "ingested_at": ingested_at,
            })
        except (ValueError, KeyError, TypeError) as exc:
            skipped += 1
            log.warning("Skipping malformed message p%s@%s: %s", partition, offset, exc)
    return records, skipped


def to_arrow(records: list[dict[str, Any]]) -> pa.Table:
    return pa.Table.from_pylist(records, schema=SCHEMA)


def to_parquet_bytes(table: pa.Table) -> bytes:
    buf = io.BytesIO()
    pq.write_table(table, buf, compression="snappy")
    return buf.getvalue()


def to_rows(records: list[dict[str, Any]]) -> list[tuple]:
    """Tuples in INSERT_SQL column order."""
    return [(r["location_id"], r["sensor_id"], r["city"], r["parameter"], r["unit"], r["value"],
             r["measured_at"], r["ingested_at"], r["kafka_offset"]) for r in records]


def s3_key(records: list[dict[str, Any]], now: datetime) -> str:
    """Partition by the UTC date the batch was landed; name by landing time and first offset."""
    first_offset = min(r["kafka_offset"] for r in records)
    return f"raw/stream/date={now:%Y-%m-%d}/part-{now:%Y%m%dT%H%M%SZ}-{first_offset}.parquet"


class BatchSink:
    """Writes one batch to S3 and Postgres. Raises on failure so offsets are not committed."""

    def __init__(self, settings: Settings):
        import psycopg
        self.settings = settings
        self.s3 = s3_client(settings)
        self.pg = psycopg.connect(settings.pg_dsn, autocommit=False)

    def write(self, records: list[dict[str, Any]]) -> tuple[str, int]:
        now = datetime.now(timezone.utc)
        key = s3_key(records, now)
        self.s3.put_object(Bucket=self.settings.s3_bucket, Key=key,
                           Body=to_parquet_bytes(to_arrow(records)),
                           ContentType="application/vnd.apache.parquet")
        try:
            with self.pg.cursor() as cur:
                cur.executemany(INSERT_SQL, to_rows(records))
                inserted = cur.rowcount
            self.pg.commit()
        except Exception:
            self.pg.rollback()
            raise
        return key, inserted

    def close(self) -> None:
        self.pg.close()


def make_kafka_consumer(settings: Settings):
    from confluent_kafka import Consumer
    return Consumer({
        "bootstrap.servers": settings.kafka_bootstrap,
        "group.id": GROUP_ID,
        "enable.auto.commit": False,
        "auto.offset.reset": "earliest",
        "client.id": "airaware-consumer",
    })


def run(settings: Settings, batch_size: int, max_wait: float, exit_when_idle: float | None) -> int:
    from confluent_kafka import KafkaError

    stop = False

    def _stop(signum, frame):  # noqa: ARG001
        nonlocal stop
        log.info("Signal %s received, flushing and stopping", signum)
        stop = True

    signal.signal(signal.SIGINT, _stop)
    signal.signal(signal.SIGTERM, _stop)

    consumer = make_kafka_consumer(settings)
    consumer.subscribe([settings.kafka_topic])
    sink = BatchSink(settings)
    pending: list = []          # confluent_kafka.Message objects of the open batch
    batch_started = 0.0
    last_message = time.monotonic()
    total = 0

    def flush() -> None:
        nonlocal pending, total
        if not pending:
            return
        records, skipped = parse_records(((m.partition(), m.offset(), m.value()) for m in pending),
                                         datetime.now(timezone.utc))
        if records:
            key, inserted = sink.write(records)
            log.info("Batch of %d (skipped %d): s3://%s/%s, %d new rows in Postgres",
                     len(records), skipped, settings.s3_bucket, key, inserted)
        consumer.commit(asynchronous=False)  # after S3 + Postgres both succeeded
        total += len(pending)
        pending = []

    log.info("Consumer started: topic %s, group %s, batch %d / %ss",
             settings.kafka_topic, GROUP_ID, batch_size, max_wait)
    try:
        while not stop:
            msg = consumer.poll(1.0)
            now = time.monotonic()
            if msg is not None:
                if msg.error():
                    if msg.error().code() != KafkaError._PARTITION_EOF:
                        log.warning("Kafka error: %s", msg.error())
                else:
                    if not pending:
                        batch_started = now
                    pending.append(msg)
                    last_message = now
            if pending and (len(pending) >= batch_size or now - batch_started >= max_wait):
                flush()
            if exit_when_idle is not None and not pending and now - last_message >= exit_when_idle:
                log.info("Idle for %ss, exiting", exit_when_idle)
                break
        flush()
    finally:
        consumer.close()
        sink.close()
    log.info("Consumer stopped, %d messages processed", total)
    return 0


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="Kafka -> S3 Parquet + Postgres consumer")
    ap.add_argument("--batch-size", type=int, default=500)
    ap.add_argument("--max-wait", type=float, default=30.0, help="seconds before a partial batch is flushed")
    ap.add_argument("--exit-when-idle", type=float, default=None,
                    help="exit after this many seconds without messages (default: run forever)")
    args = ap.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(levelname)s %(message)s")
    return run(get_settings(), args.batch_size, args.max_wait, args.exit_when_idle)


if __name__ == "__main__":
    raise SystemExit(main())
