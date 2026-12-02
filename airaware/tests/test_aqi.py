import pytest

from ingestion.aqi import category, compute_aqi, sub_index, to_naqi_units


@pytest.mark.parametrize("pol,conc,expected", [
    ("pm25", 0, 0),
    ("pm25", 30, 50),        # top of Good
    ("pm25", 60, 100),       # top of Satisfactory
    ("pm25", 75, 150),       # middle of Moderate
    ("pm25", 120, 300),
    ("pm25", 250, 400),      # Very Poor / Severe boundary
    ("pm25", 251, 401),      # just Severe
    ("pm25", 2000, 500),     # capped
    ("pm10", 100, 100),
    ("pm10", 175, 150),
    ("pm10", 431, 401),
    ("no2", 180, 200),
    ("o3", 168, 200),
    ("co", 1.0, 50),
    ("co", 10, 200),
    ("so2", 1600, 400),
    ("nh3", 400, 100),
    ("pm25", 75.25, 151),    # 150.5 rounds half up, matching SQL
])
def test_sub_index_breakpoints(pol, conc, expected):
    assert sub_index(pol, conc) == expected


def test_negative_or_missing_is_ignored():
    assert sub_index("pm25", -5) is None
    assert sub_index("pm25", None) is None


@pytest.mark.parametrize("aqi,name", [
    (0, "Good"), (50, "Good"), (51, "Satisfactory"), (101, "Moderate"),
    (201, "Poor"), (301, "Very Poor"), (400, "Very Poor"), (401, "Severe"), (500, "Severe"),
])
def test_category(aqi, name):
    assert category(aqi) == name


def test_overall_takes_max_and_names_dominant():
    r = compute_aqi({"pm25": 280, "pm10": 300, "no2": 60})
    assert r.dominant == "pm25"
    assert r.aqi == r.sub_indices["pm25"] > 400
    assert r.category == "Severe" and r.is_severe


def test_needs_three_pollutants():
    assert compute_aqi({"pm25": 100, "pm10": 150}) is None


def test_needs_particulate():
    assert compute_aqi({"no2": 50, "so2": 20, "o3": 40}) is None


def test_hour_coverage_rule_drops_thin_averages():
    avgs = {"pm25": 100, "pm10": 150, "no2": 50}
    assert compute_aqi(avgs, {"pm25": 24, "pm10": 24, "no2": 24}) is not None
    # NO2 has only 10 of 24 hours, leaving 2 pollutants -> invalid
    assert compute_aqi(avgs, {"pm25": 24, "pm10": 24, "no2": 10}) is None


def test_unit_conversion():
    assert to_naqi_units("pm25", 42.0, "µg/m³") == 42.0
    assert to_naqi_units("co", 1500, "µg/m³") == pytest.approx(1.5)
    assert to_naqi_units("co", 1.0, "ppm") == pytest.approx(1.1456, rel=1e-3)
    assert to_naqi_units("no2", 10, "ppb") == pytest.approx(18.82, rel=1e-3)
    assert to_naqi_units("o3", 0.05, "ppm") == pytest.approx(98.16, rel=1e-3)
    assert to_naqi_units("pm25", 1.0, "furlongs") is None


def test_dbt_parity_seed_matches_python():
    """The dbt macro is tested against this seed; the seed must agree with this module."""
    import csv
    from pathlib import Path
    seed = Path(__file__).parents[1] / "dbt" / "airaware" / "seeds" / "naqi_parity_cases.csv"
    rows = list(csv.DictReader(seed.open(encoding="utf-8")))
    assert len(rows) >= 15
    for r in rows:
        si = sub_index(r["pollutant"], float(r["concentration"]))
        assert si == int(r["expected_subindex"]), r
        assert category(si) == r["expected_category"], r
