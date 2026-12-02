"""Day 1: find live OpenAQ stations for each candidate city and write config/cities.yaml.

Usage (from the airaware/ folder, with OPENAQ_API_KEY set):
    python -m ingestion.discover_stations
    python -m ingestion.discover_stations --dry-run   # print the coverage table only

Rules: a station counts if it is a reference monitor (not mobile), reports PM2.5 or
PM10, and has data within `active_within_days`. Up to `max_stations_per_city` stations
are kept per city, preferring PM2.5, then stations named after the city, then more pollutants
(needed for the 3-pollutant AQI rule). A station belongs only to its nearest candidate city.
Many stations list a retired sensor next to its replacement, so the shortlisted stations are
checked with /locations/{id}/latest and only sensors with a reading inside the window are kept.
Cost: one API call per candidate city plus up to 9 per city for the sensor check (~200 total).
"""
from __future__ import annotations

import argparse
import logging
import math
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable

import yaml

from ingestion.openaq_client import OpenAQClient
from ingestion.settings import get_settings

ROOT = Path(__file__).resolve().parents[1]
TARGETS = ROOT / "config" / "target_cities.yaml"
OUTPUT = ROOT / "config" / "cities.yaml"
AQI_PARAMS = {"pm25", "pm10", "no2", "so2", "co", "o3", "nh3"}
log = logging.getLogger("discover")


def _parse_ts(value: dict | None) -> datetime | None:
    if not value or not value.get("utc"):
        return None
    return datetime.fromisoformat(value["utc"].replace("Z", "+00:00"))


def summarise_location(loc: dict[str, Any]) -> dict[str, Any]:
    sensors = loc.get("sensors") or []
    options: dict[str, list[dict[str, Any]]] = {}
    for sen in sensors:
        if sen.get("parameter") and sen["parameter"]["name"] in AQI_PARAMS:
            options.setdefault(sen["parameter"]["name"], []).append(
                {"id": sen["id"], "unit": sen["parameter"].get("units")})
    params = sorted({s["parameter"]["name"] for s in sensors if s.get("parameter")} & AQI_PARAMS)
    coords = loc.get("coordinates") or {}
    last = _parse_ts(loc.get("datetimeLast"))
    return {
        "location_id": loc["id"],
        "name": loc.get("name"),
        "lat": coords.get("latitude"),
        "lon": coords.get("longitude"),
        "provider": (loc.get("provider") or {}).get("name"),
        "parameters": params,
        # Many stations keep a retired sensor next to its replacement for the same pollutant.
        # Until refine_with_latest() checks real readings, prefer the higher (newer) sensor id.
        "sensors": {p: max(opts, key=lambda o: o["id"]) for p, opts in options.items()},
        "_options": options,
        "last_seen": last.isoformat() if last else None,
        "_last": last,
        "is_monitor": loc.get("isMonitor", True),
        "is_mobile": loc.get("isMobile", False),
    }


def _km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    """Great-circle distance in km."""
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp, dl = p2 - p1, math.radians(lon2 - lon1)
    a = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2 * 6371 * math.asin(math.sqrt(a))


def nearest_city(lat: float | None, lon: float | None, cities: list[dict[str, Any]]) -> str | None:
    if lat is None or lon is None:
        return None
    return min(cities, key=lambda c: _km(lat, lon, c["lat"], c["lon"]))["name"]


def refine_with_latest(summary: dict[str, Any], latest: list[dict[str, Any]],
                       active_since: datetime) -> dict[str, Any]:
    """Use a /locations/{id}/latest response to keep, per pollutant, the sensor with the newest
    reading, dropping pollutants whose sensors have all gone quiet since active_since."""
    seen = {int(r["sensorsId"]): _parse_ts(r.get("datetime")) for r in latest if r.get("sensorsId") is not None}
    sensors = {}
    for param, opts in summary["_options"].items():
        fresh = [(seen[o["id"]], o) for o in opts if seen.get(o["id"]) and seen[o["id"]] >= active_since]
        if fresh:
            sensors[param] = max(fresh, key=lambda t: t[0])[1]
    return {**summary, "sensors": sensors, "parameters": sorted(sensors), "_checked": True}


def pick_stations(locations: list[dict[str, Any]], max_n: int, active_since: datetime,
                  city_name: str | None = None,
                  fetch_latest: Callable[[int], list[dict[str, Any]]] | None = None,
                  shortlist_factor: int = 3) -> list[dict[str, Any]]:
    """Keep live, fixed, particulate-reporting monitors. Prefer PM2.5, then stations whose name
    mentions the city (not a satellite town), then more pollutants, then the freshest.
    With fetch_latest, the best max_n * shortlist_factor candidates are checked sensor by sensor."""
    city = (city_name or "").lower()

    def rank(s: dict[str, Any]):
        return ("pm25" in s["parameters"], bool(city) and city in (s["name"] or "").lower(),
                len(s["parameters"]), s["_last"])

    usable = [
        s for s in (summarise_location(l) for l in locations)
        if s["is_monitor"] and not s["is_mobile"]
        and s["_last"] and s["_last"] >= active_since
        and ({"pm25", "pm10"} & set(s["parameters"]))
    ]
    usable.sort(key=rank, reverse=True)
    if fetch_latest is not None:
        checked = []
        for s in usable[:max_n * shortlist_factor]:
            try:
                s = refine_with_latest(s, fetch_latest(s["location_id"]), active_since)
            except Exception as exc:  # one bad station must not stop discovery
                log.warning("location %s: latest check failed: %s", s["location_id"], exc)
                continue
            if {"pm25", "pm10"} & set(s["parameters"]):
                checked.append(s)
        usable = sorted(checked, key=rank, reverse=True)
    chosen = usable[:max_n]
    for s in chosen:
        for k in ("_last", "is_monitor", "is_mobile", "_options", "_checked"):
            s.pop(k, None)
    return chosen


def discover(client: OpenAQClient, targets: dict[str, Any]) -> list[dict[str, Any]]:
    active_since = datetime.now(timezone.utc) - timedelta(days=targets["active_within_days"])
    result = []
    for city in targets["cities"]:
        params = {"coordinates": f"{city['lat']},{city['lon']}", "radius": targets["radius_m"]}
        locations = list(client.paginate("/locations", params, limit=100, max_pages=3))
        # Search circles overlap (Delhi/Gurugram): a station belongs only to its nearest city.
        own = [l for l in locations
               if nearest_city((l.get("coordinates") or {}).get("latitude"),
                               (l.get("coordinates") or {}).get("longitude"),
                               targets["cities"]) in (city["name"], None)]
        stations = pick_stations(own, targets["max_stations_per_city"], active_since, city["name"],
                                 fetch_latest=lambda loc_id: client.get(f"/locations/{loc_id}/latest")
                                 .get("results", []))
        log.info("%-20s %3d found, %3d nearest, %d chosen", city["name"], len(locations), len(own), len(stations))
        result.append({**city, "stations": stations})
    return result


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--dry-run", action="store_true", help="print the table, do not write cities.yaml")
    ap.add_argument("--min-cities", type=int, default=15)
    args = ap.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(message)s")

    targets = yaml.safe_load(TARGETS.read_text(encoding="utf-8"))
    cities = discover(OpenAQClient(get_settings().openaq_api_key or None), targets)
    covered = [c for c in cities if c["stations"]]

    print(f"\n{'City':20} {'Stations':>8}  Pollutants")
    for c in cities:
        pols = sorted({p for s in c["stations"] for p in s["parameters"]})
        print(f"{c['name']:20} {len(c['stations']):>8}  {', '.join(pols) or '-'}")
    print(f"\n{len(covered)} of {len(cities)} candidate cities have live stations.")

    missing_must = [m for m in targets.get("must_have", []) if m not in {c["name"] for c in covered}]
    if missing_must:
        print(f"WARNING: must-have cities without live stations: {', '.join(missing_must)}")
    if len(covered) < args.min_cities:
        print(f"WARNING: only {len(covered)} cities covered, target is {args.min_cities}. "
              "Add spare cities to target_cities.yaml or raise radius/active_within_days.")

    if not args.dry_run:
        OUTPUT.write_text(yaml.safe_dump(
            {"generated_at": datetime.now(timezone.utc).isoformat(), "cities": covered},
            sort_keys=False, allow_unicode=True), encoding="utf-8")
        print(f"Wrote {OUTPUT}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
