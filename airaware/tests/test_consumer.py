import io
import json
from datetime import datetime, timezone
from pathlib import Path

import pyarrow.parquet as pq

from ingestion.consumer import SCHEMA, parse_records, s3_key, to_arrow, to_parquet_bytes, to_rows
from ingestion.producer import build_messages

FIXTURE = json.loads((Path(__file__).parent / "fixtures" / "latest_sample.json").read_text(encoding="utf-8"))
STATION = {"city": "Delhi", "location_id": 5586,
           "sensors": {12234768: ("pm10", "µg/m³"), 12234766: ("no2", "ppb")}}
NOW = datetime(2026, 12, 2, 6, 30, 5, tzinfo=timezone.utc)


def kafka_batch():
    """What the consumer sees: (partition, offset, value bytes) for the producer's messages."""
    msgs = build_messages(STATION, FIXTURE["5586"], already_sent={})
    return [(1, 40 + i, json.dumps(m).encode()) for i, m in enumerate(msgs)]


def test_parse_records_types_and_kafka_metadata():
    records, skipped = parse_records(kafka_batch(), NOW)
    assert skipped == 0 and len(records) == 2
    r = records[0]
    assert r["measured_at"] == datetime(2026, 12, 2, 1, 15, tzinfo=timezone.utc)
    assert (r["sensor_id"], r["parameter"], r["unit"], r["value"]) == (12234768, "pm10", "µg/m³", 302.67)
    assert (r["kafka_partition"], r["kafka_offset"], r["ingested_at"]) == (1, 40, NOW)


def test_parse_records_skips_malformed():
    bad = [(0, 1, b"not json"), (0, 2, json.dumps({"sensor_id": 1}).encode())]
    records, skipped = parse_records(kafka_batch() + bad, NOW)
    assert len(records) == 2 and skipped == 2


def test_arrow_table_and_parquet_round_trip():
    records, _ = parse_records(kafka_batch(), NOW)
    table = to_arrow(records)
    assert table.schema == SCHEMA and table.num_rows == 2
    back = pq.read_table(io.BytesIO(to_parquet_bytes(table)))
    assert back.column("sensor_id").to_pylist() == [12234768, 12234766]
    assert back.column("measured_at").to_pylist()[0] == datetime(2026, 12, 2, 1, 15, tzinfo=timezone.utc)


def test_rows_match_insert_column_order():
    records, _ = parse_records(kafka_batch(), NOW)
    assert to_rows(records)[1] == (5586, 12234766, "Delhi", "no2", "ppb", 58.86,
                                   datetime(2026, 12, 2, 1, 15, tzinfo=timezone.utc), NOW, 41)


def test_s3_key_partitioned_by_date_with_first_offset():
    records, _ = parse_records(kafka_batch(), NOW)
    assert s3_key(records, NOW) == "raw/stream/date=2026-12-02/part-20261202T063005Z-40.parquet"
