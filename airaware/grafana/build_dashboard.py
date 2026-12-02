"""Generates grafana/dashboards/airaware-india.json (provisioned into Grafana).

Edit here, then run:  python grafana/build_dashboard.py
"""
from __future__ import annotations

import json
from pathlib import Path

DS = {"type": "grafana-postgresql-datasource", "uid": "airaware-pg"}
OUT = Path(__file__).parent / "dashboards" / "airaware-india.json"

# CPCB AQI category colours.
BANDS = [(None, "#009865", "Good"), (51, "#84CF33", "Satisfactory"), (101, "#FFFF00", "Moderate"),
         (201, "#FF9933", "Poor"), (301, "#FF0000", "Very Poor"), (401, "#C00000", "Severe")]
AQI_THRESHOLDS = {"mode": "absolute",
                  "steps": [{"color": c, "value": v} for v, c, _ in BANDS]}
CATEGORY_MAPPINGS = [{"type": "value", "options": {
    name: {"color": c, "index": i} for i, (_, c, name) in enumerate(BANDS)}}]

M = "analytics_marts"
I = "analytics_intermediate"

_next_id = 0


def panel(kind, title, grid, targets, **extra):
    global _next_id
    _next_id += 1
    p = {"id": _next_id, "type": kind, "title": title, "datasource": DS,
         "gridPos": dict(zip(("x", "y", "w", "h"), grid)),
         "targets": [{"refId": chr(65 + i), "datasource": DS, "editorMode": "code", "rawQuery": True,
                      "format": fmt, "rawSql": sql.strip()} for i, (sql, fmt) in enumerate(targets)]}
    p.update(extra)
    return p


LATEST = f"""
select * from (
  select distinct on (city)
         city, aqi, category, dominant_pollutant, pollutants_used,
         hour as as_of_ist,
         round(extract(epoch from now() - hour) / 3600)::int as hours_old
  from {M}.fct_city_aqi_hourly
  where city in ($city)
  order by city, hour desc
) t order by aqi desc
"""

# Numeric-only versions for the bar gauge and pie (one string column for the names).
LATEST_AQI = f"""
select city, aqi from (
  select distinct on (city) city, aqi from {M}.fct_city_aqi_hourly
  where city in ($city) order by city, hour desc
) t order by aqi desc
"""

panels = [
    {"id": 100, "type": "text", "title": "", "gridPos": {"x": 0, "y": 0, "w": 24, "h": 3},
     "options": {"mode": "markdown", "content":
                 "**Indian National AQI (CPCB)** for 20 cities from OpenAQ: rolling 24 h averages "
                 "(8 h for O3 and CO), valid only with 3+ pollutants incl. PM. "
                 "<span style='background:#009865;color:#fff;padding:0 6px'>Good 0-50</span> "
                 "<span style='background:#84CF33;padding:0 6px'>Satisfactory 51-100</span> "
                 "<span style='background:#FFFF00;padding:0 6px'>Moderate 101-200</span> "
                 "<span style='background:#FF9933;padding:0 6px'>Poor 201-300</span> "
                 "<span style='background:#FF0000;color:#fff;padding:0 6px'>Very Poor 301-400</span> "
                 "<span style='background:#C00000;color:#fff;padding:0 6px'>Severe 401-500</span> "
                 "· Source data lags about 5 h; the archive (history) lands about 72 h late."}},

    panel("bargauge", "Latest AQI by city", (0, 3, 10, 13), [(LATEST_AQI, "table")],
          options={"orientation": "horizontal", "displayMode": "basic", "showUnfilled": True,
                   "valueMode": "text", "namePlacement": "left", "sizing": "auto",
                   "reduceOptions": {"values": True, "calcs": ["lastNotNull"], "fields": ""}},
          fieldConfig={"defaults": {"min": 0, "max": 500, "thresholds": AQI_THRESHOLDS,
                                    "color": {"mode": "thresholds"}, "displayName": "${__data.fields.city}"},
                       "overrides": []}),

    panel("table", "City ranking (latest valid hour)", (10, 3, 14, 13), [(LATEST, "table")],
          options={"showHeader": True, "cellHeight": "sm", "footer": {"show": False}},
          fieldConfig={"defaults": {"custom": {"align": "auto", "cellOptions": {"type": "auto"}}},
                       "overrides": [
                           {"matcher": {"id": "byName", "options": "aqi"}, "properties": [
                               {"id": "displayName", "value": "AQI"},
                               {"id": "thresholds", "value": AQI_THRESHOLDS},
                               {"id": "custom.cellOptions", "value": {"type": "color-background", "mode": "basic"}},
                               {"id": "custom.width", "value": 70}]},
                           {"matcher": {"id": "byName", "options": "category"}, "properties": [
                               {"id": "mappings", "value": CATEGORY_MAPPINGS},
                               {"id": "custom.cellOptions", "value": {"type": "color-background", "mode": "basic"}},
                               {"id": "custom.width", "value": 110}]},
                           {"matcher": {"id": "byName", "options": "dominant_pollutant"},
                            "properties": [{"id": "displayName", "value": "Dominant"}, {"id": "custom.width", "value": 90}]},
                           {"matcher": {"id": "byName", "options": "pollutants_used"},
                            "properties": [{"id": "displayName", "value": "Pollutants used"}]},
                           {"matcher": {"id": "byName", "options": "as_of_ist"},
                            "properties": [{"id": "displayName", "value": "As of (IST)"},
                                           {"id": "unit", "value": "time:DD MMM HH:mm"}, {"id": "custom.width", "value": 110}]},
                           {"matcher": {"id": "byName", "options": "hours_old"},
                            "properties": [{"id": "displayName", "value": "Age (h)"}, {"id": "custom.width", "value": 70}]},
                       ]}),

    panel("timeseries", "Daily AQI per city", (0, 16, 16, 11), [(f"""
select date_ist::timestamp as time, city as metric, aqi
from {M}.fct_city_aqi_daily
where city in ($city) and $__timeFilter(date_ist::timestamp)
order by 1
""", "time_series")],
          options={"legend": {"displayMode": "list", "placement": "bottom", "showLegend": True},
                   "tooltip": {"mode": "multi", "sort": "desc"}},
          fieldConfig={"defaults": {"min": 0, "max": 500, "unit": "none",
                                    "custom": {"lineWidth": 2, "pointSize": 4, "showPoints": "auto", "spanNulls": False,
                                               "thresholdsStyle": {"mode": "dashed+area"}, "fillOpacity": 0},
                                    "thresholds": AQI_THRESHOLDS, "color": {"mode": "palette-classic"}},
                       "overrides": []}),

    panel("barchart", "Days per AQI category (selected range)", (16, 16, 8, 11), [(f"""
select city,
  count(*) filter (where category = 'Good')         as "Good",
  count(*) filter (where category = 'Satisfactory') as "Satisfactory",
  count(*) filter (where category = 'Moderate')     as "Moderate",
  count(*) filter (where category = 'Poor')         as "Poor",
  count(*) filter (where category = 'Very Poor')    as "Very Poor",
  count(*) filter (where category = 'Severe')       as "Severe"
from {M}.fct_city_aqi_daily
where city in ($city) and $__timeFilter(date_ist::timestamp)
group by city
order by count(*) filter (where category in ('Poor', 'Very Poor', 'Severe')) desc, city
""", "table")],
          options={"orientation": "horizontal", "stacking": "normal", "showValue": "never", "barWidth": 0.8,
                   "xTickLabelSpacing": 0, "legend": {"displayMode": "list", "placement": "bottom", "showLegend": True},
                   "tooltip": {"mode": "multi"}},
          fieldConfig={"defaults": {"custom": {"fillOpacity": 90, "lineWidth": 0}},
                       "overrides": [{"matcher": {"id": "byName", "options": name},
                                      "properties": [{"id": "color", "value": {"mode": "fixed", "fixedColor": c}}]}
                                     for _, c, name in BANDS]}),

    panel("timeseries", "PM2.5 daily average (µg/m³), dashed line = 24 h standard (60)", (0, 27, 16, 10), [(f"""
select date_ist::timestamp as time, city as metric, round(daily_avg::numeric, 1) as pm25
from {M}.fct_city_pollutant_daily
where parameter = 'pm25' and city in ($city) and $__timeFilter(date_ist::timestamp)
order by 1
""", "time_series")],
          options={"legend": {"displayMode": "list", "placement": "bottom", "showLegend": True},
                   "tooltip": {"mode": "multi", "sort": "desc"}},
          fieldConfig={"defaults": {"unit": "suffix: µg/m³", "min": 0,
                                    "custom": {"lineWidth": 2, "thresholdsStyle": {"mode": "dashed"}},
                                    "thresholds": {"mode": "absolute", "steps": [{"color": "transparent", "value": None},
                                                                                 {"color": "red", "value": 60}]}},
                       "overrides": []}),

    panel("piechart", "Dominant pollutant (city-days, selected range)", (16, 27, 8, 10), [(f"""
select dominant_pollutant as metric, count(*) as days
from {M}.fct_city_aqi_daily
where city in ($city) and $__timeFilter(date_ist::timestamp)
group by 1 order by 2 desc
""", "table")],
          options={"pieType": "donut", "displayLabels": ["name", "percent"],
                   "legend": {"displayMode": "table", "placement": "right", "values": ["value"], "showLegend": True},
                   "reduceOptions": {"values": True, "calcs": ["lastNotNull"], "fields": ""}},
          fieldConfig={"defaults": {"displayName": "${__data.fields.metric}"}, "overrides": []}),

    panel("geomap", "Stations (colour = city's latest AQI)", (0, 37, 12, 13), [(f"""
select s.station_name, s.city, s.lat as latitude, s.lon as longitude, a.aqi
from {M}.dim_station s
left join (select distinct on (city) city, aqi from {M}.fct_city_aqi_hourly order by city, hour desc) a using (city)
where s.city in ($city)
""", "table")],
          options={"view": {"id": "coords", "lat": 22.5, "lon": 80.5, "zoom": 4.1},
                   "controls": {"showZoom": True, "mouseWheelZoom": False},
                   # OpenStreetMap tiles: Grafana's default CARTO basemap now needs an API key.
                   "basemap": {"type": "xyz", "name": "OpenStreetMap",
                               "config": {"url": "https://tile.openstreetmap.org/{z}/{x}/{y}.png",
                                          "attribution": "© OpenStreetMap contributors"}},
                   "layers": [{"type": "markers", "name": "Stations", "tooltip": True,
                               "location": {"mode": "coords", "latitude": "latitude", "longitude": "longitude"},
                               "config": {"showLegend": True,
                                          "style": {"size": {"fixed": 7},
                                                    "color": {"field": "aqi"},
                                                    "opacity": 0.85}}}],
                   "tooltip": {"mode": "details"}},
          fieldConfig={"defaults": {"thresholds": AQI_THRESHOLDS, "color": {"mode": "thresholds"}},
                       "overrides": []}),

    panel("table", "Data freshness by city", (12, 37, 12, 13), [(f"""
with stream as (
  select s.city, max(r.measured_at) as last_stream
  from raw.stream_readings r join raw.stations s using (location_id) group by 1
), archive as (
  select city, max(hour) as last_archive
  from {I}.int_hourly_readings where source = 'archive' group by 1
), silent as (
  select city, count(*) filter (where last_seen is null or last_seen < now() - interval '24 hours') as silent_24h,
         count(*) as stations
  from {M}.dim_station group by 1
)
select c.city, si.stations, si.silent_24h as "silent >24h",
       st.last_stream as "last stream (IST)",
       round(extract(epoch from now() - st.last_stream) / 3600)::int as "stream age h",
       ar.last_archive as "last archive (IST)"
from {M}.dim_city c
left join stream st using (city) left join archive ar using (city) left join silent si using (city)
where c.city in ($city)
order by "stream age h" desc nulls first, c.city
""", "table")],
          options={"showHeader": True, "cellHeight": "sm", "footer": {"show": False}},
          fieldConfig={"defaults": {"custom": {"align": "auto"}},
                       "overrides": [
                           {"matcher": {"id": "byRegexp", "options": "IST"},
                            "properties": [{"id": "unit", "value": "time:DD MMM HH:mm"}]},
                           {"matcher": {"id": "byName", "options": "stream age h"}, "properties": [
                               {"id": "thresholds", "value": {"mode": "absolute", "steps": [
                                   {"color": "green", "value": None}, {"color": "orange", "value": 12},
                                   {"color": "red", "value": 48}]}},
                               {"id": "custom.cellOptions", "value": {"type": "color-text"}}]},
                           {"matcher": {"id": "byName", "options": "silent >24h"}, "properties": [
                               {"id": "thresholds", "value": {"mode": "absolute", "steps": [
                                   {"color": "green", "value": None}, {"color": "red", "value": 1}]}},
                               {"id": "custom.cellOptions", "value": {"type": "color-text"}}]},
                       ]}),

    panel("timeseries", "Sensor-hours loaded per day (archive vs stream; gaps = missing upstream data)",
          (0, 50, 14, 9), [(f"""
select date_trunc('day', hour) as time, source as metric, count(*) as sensor_hours
from {I}.int_hourly_readings
where $__timeFilter(hour)
group by 1, 2 order by 1
""", "time_series")],
          options={"legend": {"displayMode": "list", "placement": "bottom", "showLegend": True},
                   "tooltip": {"mode": "multi"}},
          fieldConfig={"defaults": {"min": 0, "custom": {"drawStyle": "bars", "fillOpacity": 70,
                                                         "stacking": {"mode": "normal"}, "lineWidth": 0}},
                       "overrides": []}),

    panel("table", "Data quality: sensors losing >5% of hours to QC (stuck values, PM2.5 > PM10)",
          (14, 50, 10, 9), [(f"""
select city, sensor_id, parameter, count(*) as hours,
       sum((not passes_qc)::int) as rejected,
       round(100.0 * sum((not passes_qc)::int) / count(*), 1) as "% rejected"
from {I}.int_hourly_readings_qc
where city in ($city) and $__timeFilter(hour)
group by 1, 2, 3
having sum((not passes_qc)::int) > 0.05 * count(*)
order by 6 desc
""", "table")],
          options={"showHeader": True, "cellHeight": "sm", "footer": {"show": False}},
          fieldConfig={"defaults": {"custom": {"align": "auto"}},
                       "overrides": [{"matcher": {"id": "byName", "options": "% rejected"}, "properties": [
                           {"id": "thresholds", "value": {"mode": "absolute", "steps": [
                               {"color": "orange", "value": None}, {"color": "red", "value": 20}]}},
                           {"id": "custom.cellOptions", "value": {"type": "color-text"}}]}]}),
]

dashboard = {
    "uid": "airaware-india",
    "title": "AirAware India",
    "tags": ["airaware", "aqi"],
    "timezone": "Asia/Kolkata",
    "editable": False,
    "graphTooltip": 1,
    "refresh": "15m",
    "schemaVersion": 41,
    "time": {"from": "now-90d", "to": "now"},
    "timepicker": {"refresh_intervals": ["15m", "1h", "6h"]},
    "templating": {"list": [{
        "name": "city", "label": "City", "type": "query", "datasource": DS,
        "query": f"select city from {M}.dim_city order by city", "definition": f"select city from {M}.dim_city order by city",
        "multi": True, "includeAll": True, "current": {"selected": True, "text": ["All"], "value": ["$__all"]},
        "refresh": 1, "sort": 1}]},
    "annotations": {"list": []},
    "panels": panels,
}

OUT.parent.mkdir(parents=True, exist_ok=True)
OUT.write_text(json.dumps(dashboard, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
print(f"wrote {OUT} ({len(panels)} panels)")
