"""Day 2: poll OpenAQ for the latest reading of every chosen station and publish to Kafka.

One API call per station per cycle (45 stations = 45 calls/hour, ~2% of the free limit).
Readings already sent are skipped using a small state file, so a station that has not
updated since the last cycle produces nothing.

Usage:
    python -m ingestion.producer            # loop forever, every --interval seconds (default 3600)
    python -m ingestion.producer --once     # one cycle, then exit
    python -m ingestion.producer --once --fixture tests/fixtures/latest_sample.json  # offline test

Message: key = location_id, value = JSON
  {location_id, sensor_id, city, parameter, unit, value, measured_at, source}
"""
from __future__ import annotations

import argparse
import json
import logging
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable

import yaml

from ingestion.settings import Settings, get_settings

log = logging.getLogger("producer")


def load_stations(cities_file: Path) -> list[dict[str, Any]]:
    """Flatten cities.yaml into one entry per station with a sensor_id -> (param, unit) map."""
    data = yaml.safe_load(cities_file.read_text(encoding="utf-8"))
    stations = []
    for city in data["cities"]:
        for st in city["stations"]:
            sensor_map = {int(v["id"]): (param, v.get("unit") or "") for param, v in st["sensors"].items()}
            stations.append({"city": city["name"], "location_id": int(st["location_id"]), "sensors": sensor_map})
    return stations


def build_messages(station: dict[str, Any], latest_results: Iterable[dict[str, Any]],
                   already_sent: dict[str, str]) -> list[dict[str, Any]]:
    """Turn a /locations/{id}/latest response into Kafka messages, skipping unknown sensors,
    missing values and readings at or before the last one sent for that sensor."""
    msgs = []
    for r in latest_results:
        sensor_id = int(r.get("sensorsId", -1))
        if sensor_id not in station["sensors"] or r.get("value") is None:
            continue
        measured_at = (r.get("datetime") or {}).get("utc")
        if not measured_at:
            continue
        last = already_sent.get(str(sensor_id))
        if last and measured_at <= last:
            continue
        param, unit = station["sensors"][sensor_id]
        msgs.append({
            "location_id": station["location_id"],
            "sensor_id": sensor_id,
            "city": station["city"],
            "parameter": param,
            "unit": unit,
            "value": float(r["value"]),
            "measured_at": measured_at,
            "source": "openaq-latest",
        })
    return msgs


class StateStore:
    """Remembers the newest measured_at sent per sensor (ISO-8601 UTC strings sort correctly)."""

    def __init__(self, path: Path):
        self.path = path
        self.data: dict[str, str] = json.loads(path.read_text(encoding="utf-8")) if path.exists() else {}

    def update(self, msgs: list[dict[str, Any]]) -> None:
        for m in msgs:
            key = str(m["sensor_id"])
            if m["measured_at"] > self.data.get(key, ""):
                self.data[key] = m["measured_at"]

    def save(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.path.with_suffix(".tmp")
        tmp.write_text(json.dumps(self.data, indent=0, sort_keys=True), encoding="utf-8")
        tmp.replace(self.path)


def make_kafka_producer(settings: Settings):
    from confluent_kafka import Producer
    return Producer({
        "bootstrap.servers": settings.kafka_bootstrap,
        "acks": "all",
        "enable.idempotence": True,
        "linger.ms": 50,
        "client.id": "airaware-producer",
    })


def run_cycle(settings: Settings, stations, fetch_latest, kafka, state: StateStore) -> int:
    sent = 0
    failures: list[str] = []

    def on_delivery(err, msg):
        if err is not None:
            failures.append(str(err))

    for st in stations:
        try:
            results = fetch_latest(st["location_id"])
        except Exception as exc:  # keep going: one bad station must not stop the cycle
            log.warning("location %s: fetch failed: %s", st["location_id"], exc)
            continue
        msgs = build_messages(st, results, state.data)
        for m in msgs:
            kafka.produce(settings.kafka_topic, key=str(m["location_id"]),
                          value=json.dumps(m).encode(), on_delivery=on_delivery)
        kafka.poll(0)
        state.update(msgs)
        sent += len(msgs)

    remaining = kafka.flush(30)
    if remaining or failures:
        raise RuntimeError(f"Kafka delivery failed ({remaining} unflushed, {len(failures)} errors): "
                           f"{failures[:3]}")
    state.save()  # only after Kafka confirmed every message
    return sent


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="OpenAQ -> Kafka producer")
    ap.add_argument("--once", action="store_true")
    ap.add_argument("--interval", type=int, default=3600)
    ap.add_argument("--fixture", type=Path, help="JSON file {location_id: [latest results]} instead of the API")
    args = ap.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(levelname)s %(message)s")

    settings = get_settings()
    stations = load_stations(settings.cities_file)
    state = StateStore(settings.state_dir / "producer_state.json")

    if args.fixture:
        fixture = json.loads(args.fixture.read_text(encoding="utf-8"))
        fetch_latest = lambda loc_id: fixture.get(str(loc_id), [])  # noqa: E731
    else:
        from ingestion.openaq_client import OpenAQClient
        client = OpenAQClient(settings.openaq_api_key or None)
        fetch_latest = lambda loc_id: client.get(f"/locations/{loc_id}/latest").get("results", [])  # noqa: E731

    kafka = make_kafka_producer(settings)
    log.info("Producer started: %d stations, topic %s", len(stations), settings.kafka_topic)
    while True:
        started = time.monotonic()
        sent = run_cycle(settings, stations, fetch_latest, kafka, state)
        log.info("Cycle done at %s: %d new readings sent", datetime.now(timezone.utc).isoformat(), sent)
        if args.once:
            return 0
        time.sleep(max(args.interval - (time.monotonic() - started), 60))


if __name__ == "__main__":
    raise SystemExit(main())
