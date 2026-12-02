from datetime import date, datetime, timezone
from pathlib import Path

import pytest

from ingestion.archive import (SCHEMA, archive_key, backfill_window, date_range, output_key,
                               parse_archive_csv, to_arrow)

FIXTURE = (Path(__file__).parent / "fixtures" / "archive_sample.csv.gz").read_bytes()
SRC = archive_key(5586, date(2026, 11, 28))


def test_archive_and_output_keys():
    assert archive_key(5586, date(2026, 3, 7)) == \
        "records/csv.gz/locationid=5586/year=2026/month=03/location-5586-20260307.csv.gz"
    assert output_key(date(2026, 3, 7)) == "raw/archive/date=2026-03-07/readings.parquet"


def test_backfill_window_is_lag_day_plus_week_before():
    days = backfill_window(date(2026, 12, 2))
    assert days[-1] == date(2026, 11, 29)          # run day - 3
    assert days[0] == date(2026, 11, 22)           # plus 7 days before
    assert len(days) == 8 and days == sorted(days)


def test_date_range_inclusive_and_validated():
    assert date_range(date(2026, 11, 30), date(2026, 12, 2)) == \
        [date(2026, 11, 30), date(2026, 12, 1), date(2026, 12, 2)]
    with pytest.raises(ValueError):
        date_range(date(2026, 12, 2), date(2026, 12, 1))
    with pytest.raises(ValueError):
        date_range(date(2024, 1, 1), date(2026, 1, 1))


def test_parse_keeps_wanted_sensors_converts_to_utc_and_dedups():
    recs = parse_archive_csv(FIXTURE, {12234769, 12234766}, SRC)
    # humidity sensor not wanted, empty value dropped, duplicate 01:00 keeps the last row
    assert [(r["sensor_id"], r["value"]) for r in recs] == [(12234769, 212.5), (12234769, 221.0), (12234766, 41.3)]
    r = recs[0]
    assert r["measured_at"] == datetime(2026, 11, 27, 19, 15, tzinfo=timezone.utc)   # 00:45 IST
    assert r["location_name"] == "Sirifort, Delhi - CPCB"                            # id suffix stripped
    assert (r["parameter"], r["unit"], r["lat"], r["source_file"]) == ("pm25", "µg/m³", 28.5504249, SRC)


def test_records_fit_parquet_schema():
    table = to_arrow(parse_archive_csv(FIXTURE, {12234769, 12234766}, SRC))
    assert table.schema == SCHEMA and table.num_rows == 3
