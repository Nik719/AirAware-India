"""Day 3: load OpenAQ's public S3 archive (authoritative history) for our stations.

Source (public, anonymous, us-east-1), one gzip CSV per station per local day:
    s3://openaq-data-archive/records/csv.gz/locationid={id}/year={YYYY}/month={MM}/location-{id}-{YYYYMMDD}.csv.gz
Files land about 72 hours after the day ends and are sometimes patched later.

For each date this module:
  1. reads the file of every station in config/cities.yaml (a missing file is normal: counted, not fatal),
  2. keeps only the live sensor ids chosen in cities.yaml,
  3. writes one Parquet file  s3://{bucket}/raw/archive/date=YYYY-MM-DD/readings.parquet
     (fixed name, so a re-run overwrites it: idempotent),
  4. upserts rows into raw.archive_readings (ON CONFLICT (sensor_id, measured_at) DO UPDATE).
The date is the station's local (IST) calendar day, as in the archive; measured_at is stored in UTC.

Usage (from airaware/, outside Airflow):
    python -m ingestion.archive --start 2026-11-20 --end 2026-11-28
"""
from __future__ import annotations

import argparse
import csv
import gzip
import io
import logging
import re
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta, timezone
from typing import Any, Iterable

import pyarrow as pa
import pyarrow.parquet as pq

from ingestion.producer import load_stations
from ingestion.settings import Settings, get_settings, s3_client

log = logging.getLogger("archive")

ARCHIVE_BUCKET = "openaq-data-archive"
ARCHIVE_REGION = "us-east-1"
LAG_DAYS = 3        # archive lands ~72h after the day ends
REPULL_DAYS = 7     # re-pull the week before that to pick up late patches
MAX_RANGE_DAYS = 400

COLUMNS = ["location_id", "sensor_id", "location_name", "parameter", "unit", "value",
           "measured_at", "lat", "lon", "source_file"]
SCHEMA = pa.schema([
    ("location_id", pa.int32()),
    ("sensor_id", pa.int32()),
    ("location_name", pa.string()),
    ("parameter", pa.string()),
    ("unit", pa.string()),
    ("value", pa.float64()),
    ("measured_at", pa.timestamp("us", tz="UTC")),
    ("lat", pa.float64()),
    ("lon", pa.float64()),
    ("source_file", pa.string()),
])
_NAME_SUFFIX = re.compile(r"-\d+$")   # archive appends an internal id: "Sirifort, Delhi - CPCB-3379479"


# ---------- pure helpers (unit tested) ----------

def archive_key(location_id: int, day: date) -> str:
    return (f"records/csv.gz/locationid={location_id}/year={day:%Y}/month={day:%m}/"
            f"location-{location_id}-{day:%Y%m%d}.csv.gz")


def output_key(day: date) -> str:
    return f"raw/archive/date={day:%Y-%m-%d}/readings.parquet"


def backfill_window(run_day: date, lag_days: int = LAG_DAYS, repull_days: int = REPULL_DAYS) -> list[date]:
    """Dates a scheduled run handles: run_day - lag_days, plus the repull_days before it (oldest first)."""
    newest = run_day - timedelta(days=lag_days)
    return [newest - timedelta(days=i) for i in range(repull_days, -1, -1)]


def date_range(start: date, end: date) -> list[date]:
    if end < start:
        raise ValueError(f"end_date {end} is before start_date {start}")
    n = (end - start).days + 1
    if n > MAX_RANGE_DAYS:
        raise ValueError(f"{n} days requested, max is {MAX_RANGE_DAYS}")
    return [start + timedelta(days=i) for i in range(n)]


def _float(value: str | None) -> float | None:
    try:
        return float(value) if value not in (None, "") else None
    except ValueError:
        return None


def parse_archive_csv(gz_bytes: bytes, sensor_ids: Iterable[int], source_file: str) -> list[dict[str, Any]]:
    """Gzip CSV from the archive -> normalised records for the wanted sensors only.
    Rows without a value or timestamp are dropped; duplicate (sensor, time) keeps the last row."""
    wanted = set(sensor_ids)
    text = gzip.decompress(gz_bytes).decode("utf-8", errors="replace")
    out: dict[tuple[int, datetime], dict[str, Any]] = {}
    for row in csv.DictReader(io.StringIO(text)):
        try:
            sensor_id = int(row["sensors_id"])
        except (KeyError, TypeError, ValueError):
            continue
        value = _float(row.get("value"))
        if sensor_id not in wanted or value is None or not row.get("datetime"):
            continue
        try:
            measured_at = datetime.fromisoformat(row["datetime"]).astimezone(timezone.utc)
        except ValueError:
            continue
        out[(sensor_id, measured_at)] = {
            "location_id": int(row["location_id"]),
            "sensor_id": sensor_id,
            "location_name": _NAME_SUFFIX.sub("", row.get("location") or "").strip() or None,
            "parameter": row.get("parameter") or "",
            "unit": row.get("units") or "",
            "value": value,
            "measured_at": measured_at,
            "lat": _float(row.get("lat")),
            "lon": _float(row.get("lon")),
            "source_file": source_file,
        }
    return list(out.values())


def to_arrow(records: list[dict[str, Any]]) -> pa.Table:
    return pa.Table.from_pylist(records, schema=SCHEMA)


# ---------- I/O ----------

def public_s3_client():
    import boto3
    from botocore import UNSIGNED
    from botocore.config import Config
    return boto3.client("s3", region_name=ARCHIVE_REGION,
                        config=Config(signature_version=UNSIGNED, max_pool_connections=16))


def fetch_archive_file(public_s3, location_id: int, day: date) -> bytes | None:
    """Return the gzip bytes, or None if the archive has no file for that station-day."""
    from botocore.exceptions import ClientError
    try:
        return public_s3.get_object(Bucket=ARCHIVE_BUCKET, Key=archive_key(location_id, day))["Body"].read()
    except ClientError as exc:
        if exc.response["Error"].get("Code") in ("NoSuchKey", "404"):
            return None
        raise


UPSERT_SQL = f"""
INSERT INTO raw.archive_readings ({", ".join(COLUMNS)})
SELECT {", ".join(COLUMNS)} FROM tmp_archive
ON CONFLICT (sensor_id, measured_at) DO UPDATE SET
    value = EXCLUDED.value, unit = EXCLUDED.unit, parameter = EXCLUDED.parameter,
    location_name = EXCLUDED.location_name, lat = EXCLUDED.lat, lon = EXCLUDED.lon,
    source_file = EXCLUDED.source_file, loaded_at = now()
"""


def upsert_readings(conn, records: list[dict[str, Any]]) -> int:
    """COPY into a temp table, then one INSERT ... ON CONFLICT. Returns rows inserted or updated."""
    with conn.cursor() as cur:
        cur.execute("CREATE TEMP TABLE tmp_archive (LIKE raw.archive_readings INCLUDING DEFAULTS) ON COMMIT DROP")
        with cur.copy(f"COPY tmp_archive ({', '.join(COLUMNS)}) FROM STDIN") as cp:
            for r in records:
                cp.write_row([r[c] for c in COLUMNS])
        cur.execute(UPSERT_SQL)
        n = cur.rowcount
    conn.commit()
    return n


def sync_stations(settings: Settings, conn) -> int:
    """Upsert raw.stations from config/cities.yaml (the station dimension for dbt)."""
    import yaml
    data = yaml.safe_load(settings.cities_file.read_text(encoding="utf-8"))
    rows = [(int(s["location_id"]), s.get("name"), c["name"], s.get("lat"), s.get("lon"),
             list(s.get("parameters") or []), s.get("last_seen"))
            for c in data["cities"] for s in c["stations"]]
    with conn.cursor() as cur:
        cur.executemany("""
            INSERT INTO raw.stations (location_id, name, city, lat, lon, parameters, last_seen)
            VALUES (%s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (location_id) DO UPDATE SET name = EXCLUDED.name, city = EXCLUDED.city,
                lat = EXCLUDED.lat, lon = EXCLUDED.lon, parameters = EXCLUDED.parameters,
                last_seen = EXCLUDED.last_seen""", rows)
    conn.commit()
    return len(rows)


def load_day(day: date, settings: Settings | None = None, workers: int = 8) -> dict[str, Any]:
    """Load one date for all stations. Returns stats for logging / XCom."""
    import psycopg
    settings = settings or get_settings()
    stations = load_stations(settings.cities_file)
    public_s3 = public_s3_client()

    def fetch(st):
        return st, fetch_archive_file(public_s3, st["location_id"], day)

    records: list[dict[str, Any]] = []
    missing: list[int] = []
    rows_by_city: dict[str, int] = {}
    with ThreadPoolExecutor(max_workers=workers) as pool:
        for st, data in pool.map(fetch, stations):
            if data is None:
                missing.append(st["location_id"])
                continue
            recs = parse_archive_csv(data, st["sensors"], archive_key(st["location_id"], day))
            records.extend(recs)
            rows_by_city[st["city"]] = rows_by_city.get(st["city"], 0) + len(recs)

    stats = {"date": day.isoformat(), "files_found": len(stations) - len(missing),
             "files_missing": len(missing), "missing_location_ids": missing,
             "rows": len(records), "rows_by_city": rows_by_city, "s3_key": None, "upserted": 0}
    if records:
        buf = io.BytesIO()
        pq.write_table(to_arrow(records), buf, compression="snappy")
        key = output_key(day)
        s3_client(settings).put_object(Bucket=settings.s3_bucket, Key=key, Body=buf.getvalue(),
                                       ContentType="application/vnd.apache.parquet")
        with psycopg.connect(settings.pg_dsn) as conn:
            stats["upserted"] = upsert_readings(conn, records)
        stats["s3_key"] = key
    log.info("%s: %d/%d files, %d missing, %d rows, s3 %s", day, stats["files_found"], len(stations),
             len(missing), len(records), stats["s3_key"])
    return stats


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="Load the OpenAQ archive for a date range")
    ap.add_argument("--start", type=date.fromisoformat, required=True)
    ap.add_argument("--end", type=date.fromisoformat, required=True)
    args = ap.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(levelname)s %(message)s")
    import psycopg
    settings = get_settings()
    with psycopg.connect(settings.pg_dsn) as conn:
        sync_stations(settings, conn)
    for day in date_range(args.start, args.end):
        load_day(day, settings)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
