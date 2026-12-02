"""Indian National Air Quality Index (NAQI, CPCB) in plain Python.

This is the reference implementation. The dbt macro on Day 4 must give the same
numbers, and tests/test_aqi.py pins the behaviour.

Inputs are averaged concentrations:
  PM10, PM2.5, NO2, SO2, NH3: 24-hour average, µg/m³
  O3: 8-hour average, µg/m³
  CO: 8-hour average, mg/m³

Rules (CPCB):
  * Sub-index by linear interpolation within the breakpoint band.
  * Overall AQI = highest sub-index; that pollutant is "dominant".
  * Valid only with at least 3 pollutants, one of which is PM2.5 or PM10.
  * A 24h average needs at least 16 hourly values.

Assumption to verify against CPCB's calculator: above the last breakpoint
("Severe"), the band width of the previous band is reused and the AQI is capped at 500.
This does not affect *whether* a city is Severe, only how far above 401 it shows.
"""
from __future__ import annotations

import math
from dataclasses import dataclass

# Upper concentration bound of each band, matched to AQI bands
# 0-50, 51-100, 101-200, 201-300, 301-400, 401-500.
_UPPER_BOUNDS: dict[str, tuple[float, ...]] = {
    "pm10": (50, 100, 250, 350, 430),
    "pm25": (30, 60, 90, 120, 250),
    "no2":  (40, 80, 180, 280, 400),
    "o3":   (50, 100, 168, 208, 748),
    "co":   (1.0, 2.0, 10, 17, 34),
    "so2":  (40, 80, 380, 800, 1600),
    "nh3":  (200, 400, 800, 1200, 1800),
}
_AQI_BOUNDS = (0, 50, 100, 200, 300, 400, 500)

CATEGORIES = (
    (50, "Good"),
    (100, "Satisfactory"),
    (200, "Moderate"),
    (300, "Poor"),
    (400, "Very Poor"),
    (500, "Severe"),
)
SEVERE_THRESHOLD = 401
MIN_HOURS_24H = 16
MIN_HOURS_8H = 6  # CPCB is silent on 8h coverage; 6 of 8 (75%) mirrors the 16-of-24 rule.
AVERAGING_HOURS = {"pm10": 24, "pm25": 24, "no2": 24, "so2": 24, "nh3": 24, "o3": 8, "co": 8}

# Molecular weights for ppb/ppm -> µg/m³ at 25 °C, 1 atm (molar volume 24.45 L).
_MW = {"no2": 46.0055, "so2": 64.066, "o3": 47.9982, "co": 28.010, "nh3": 17.031}
_MOLAR_VOLUME = 24.45


def sub_index(pollutant: str, concentration: float) -> int | None:
    """Sub-index for one pollutant, or None if the value is missing or negative."""
    if concentration is None or concentration < 0:
        return None
    bounds = _UPPER_BOUNDS[pollutant]
    lows = (0.0,) + bounds  # band i spans lows[i]..highs[i]
    highs = bounds + (bounds[-1] + (bounds[-1] - bounds[-2]),)
    for i, (lo, hi) in enumerate(zip(lows, highs)):
        if concentration <= hi or i == len(highs) - 1:
            i_lo, i_hi = _AQI_BOUNDS[i], _AQI_BOUNDS[i + 1]
            value = i_lo + (i_hi - i_lo) * (concentration - lo) / (hi - lo)
            # Round half up (150.5 -> 151). Python's round() is half-to-even, which SQL cannot match.
            return int(math.floor(min(value, 500) + 0.5))
    return None  # unreachable


def category(aqi: int) -> str:
    for upper, name in CATEGORIES:
        if aqi <= upper:
            return name
    return "Severe"


def to_naqi_units(pollutant: str, value: float, unit: str) -> float | None:
    """Convert an OpenAQ value to the unit the NAQI table expects. None if unknown."""
    u = unit.strip().lower().replace("μ", "µ").replace("³", "3")
    if pollutant == "co":
        if u in ("mg/m3",):
            return value
        if u in ("µg/m3", "ug/m3"):
            return value / 1000
        if u == "ppm":
            return value * _MW["co"] / _MOLAR_VOLUME
        if u == "ppb":
            return value / 1000 * _MW["co"] / _MOLAR_VOLUME
        return None
    if u in ("µg/m3", "ug/m3"):
        return value
    if pollutant in _MW:
        if u == "ppb":
            return value * _MW[pollutant] / _MOLAR_VOLUME
        if u == "ppm":
            return value * 1000 * _MW[pollutant] / _MOLAR_VOLUME
    return None


@dataclass(frozen=True)
class AQIResult:
    aqi: int
    category: str
    dominant: str
    pollutants_used: tuple[str, ...]
    sub_indices: dict[str, int]

    @property
    def is_severe(self) -> bool:
        return self.aqi >= SEVERE_THRESHOLD


def compute_aqi(averages: dict[str, float], hours: dict[str, int] | None = None) -> AQIResult | None:
    """Overall AQI from averaged concentrations (already in NAQI units).

    `hours` gives how many hourly values went into each average; pollutants
    below the coverage threshold are skipped. Returns None if the CPCB validity
    rule (3+ pollutants incl. PM2.5 or PM10) is not met.
    """
    subs: dict[str, int] = {}
    for pol, conc in averages.items():
        if pol not in _UPPER_BOUNDS:
            continue
        if hours is not None:
            need = MIN_HOURS_24H if AVERAGING_HOURS[pol] == 24 else MIN_HOURS_8H
            if hours.get(pol, 0) < need:
                continue
        si = sub_index(pol, conc)
        if si is not None:
            subs[pol] = si

    if len(subs) < 3 or not ({"pm25", "pm10"} & subs.keys()):
        return None
    dominant = max(subs, key=subs.get)
    aqi = subs[dominant]
    return AQIResult(aqi, category(aqi), dominant, tuple(sorted(subs)), subs)
