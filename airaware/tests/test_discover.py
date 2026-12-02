from datetime import datetime, timedelta, timezone

from ingestion.discover_stations import pick_stations

NOW = datetime.now(timezone.utc)


def loc(id_, params, days_ago=0, monitor=True, mobile=False):
    return {
        "id": id_, "name": f"Station {id_}", "isMonitor": monitor, "isMobile": mobile,
        "coordinates": {"latitude": 28.6, "longitude": 77.2},
        "provider": {"name": "CPCB"},
        "datetimeLast": {"utc": (NOW - timedelta(days=days_ago)).isoformat()},
        "sensors": [{"id": id_ * 10 + i, "parameter": {"name": p, "units": "µg/m³"}} for i, p in enumerate(params)],
    }


def test_filters_stale_mobile_and_non_pm():
    since = NOW - timedelta(days=7)
    picked = pick_stations([
        loc(1, ["pm25", "no2", "so2"]),
        loc(2, ["pm25"], days_ago=30),            # stale
        loc(3, ["pm25"], mobile=True),            # mobile
        loc(4, ["no2", "o3"]),                    # no particulate
        loc(5, ["pm10", "no2", "so2", "co"]),
    ], max_n=3, active_since=since)
    assert [s["location_id"] for s in picked] == [1, 5]


def test_prefers_pm25_then_more_pollutants_and_caps():
    since = NOW - timedelta(days=7)
    picked = pick_stations([
        loc(1, ["pm10", "no2", "so2", "co", "o3"]),
        loc(2, ["pm25", "no2"]),
        loc(3, ["pm25", "pm10", "no2", "so2"]),
        loc(4, ["pm25"]),
    ], max_n=2, active_since=since)
    assert [s["location_id"] for s in picked] == [3, 2]
    assert picked[0]["sensors"]["pm25"] == {"id": 30, "unit": "µg/m³"}


def test_prefers_station_named_after_city():
    since = NOW - timedelta(days=7)
    a, b = loc(1, ["pm25", "pm10", "no2"]), loc(2, ["pm25", "pm10", "no2"])
    a["name"], b["name"] = "Baddi - HPPCB", "Sector 22, Chandigarh - CPCC"
    picked = pick_stations([a, b], max_n=1, active_since=since, city_name="Chandigarh")
    assert [s["location_id"] for s in picked] == [2]


def test_nearest_city_resolves_overlapping_search_circles():
    from ingestion.discover_stations import nearest_city
    cities = [{"name": "Delhi", "lat": 28.6139, "lon": 77.2090},
              {"name": "Gurugram", "lat": 28.4595, "lon": 77.0266}]
    assert nearest_city(28.5504, 77.2159, cities) == "Delhi"      # Sirifort
    assert nearest_city(28.4501, 77.0263, cities) == "Gurugram"   # Vikas Sadan
    assert nearest_city(None, None, cities) is None


def test_refine_keeps_live_sensor_when_retired_twin_exists():
    since = NOW - timedelta(days=7)
    station = loc(7, ["pm25", "no2"])
    # add retired twins (lower ids) for both pollutants
    station["sensors"] += [{"id": 1, "parameter": {"name": "pm25", "units": "µg/m³"}},
                           {"id": 2, "parameter": {"name": "no2", "units": "ppb"}}]
    fresh, old = NOW.isoformat(), "2022-10-31T02:00:00+00:00"
    latest = {7: [{"sensorsId": 70, "datetime": {"utc": fresh}},      # pm25 live
                  {"sensorsId": 1, "datetime": {"utc": old}},         # pm25 retired
                  {"sensorsId": 2, "datetime": {"utc": old}}]}        # no2 retired only (71 silent)
    picked = pick_stations([station], max_n=1, active_since=since, fetch_latest=latest.get)
    assert picked[0]["sensors"] == {"pm25": {"id": 70, "unit": "µg/m³"}}
    assert picked[0]["parameters"] == ["pm25"]


def test_refine_drops_station_without_live_particulates():
    since = NOW - timedelta(days=7)
    dead, live = loc(8, ["pm25", "pm10", "no2", "so2"]), loc(9, ["pm25"])
    # station 8: only sensor 82 (no2) still reports; station 9: pm25 (90) reports
    latest = {8: [{"sensorsId": 82, "datetime": {"utc": NOW.isoformat()}}],
              9: [{"sensorsId": 90, "datetime": {"utc": NOW.isoformat()}}]}
    picked = pick_stations([dead, live], max_n=2, active_since=since, fetch_latest=latest.get)
    assert [s["location_id"] for s in picked] == [9]
