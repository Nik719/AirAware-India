# AirAware India: Research notes

_Researched 2 Dec 2026. Facts marked "verify" should be re-checked on Day 1 with a real API call._

## 1. Data sources

### OpenAQ API v3 (primary, live/hourly)
- Base URL: `https://api.openaq.org/v3/`. **API key required** (free signup at explore.openaq.org/register), passed as header `X-API-Key`.
- Rate limits (free tier): **60 requests/min and 2,000 requests/hour**, scoped to the key. 429 on breach; repeated abuse can get the key banned. Response headers `x-ratelimit-used / -limit / -remaining / -reset` let the producer throttle itself.
- Useful endpoints:
  - `GET /v3/locations` (filter by country to discover Indian stations; exact country parameter name: verify on the API reference, likely `iso=IN` or `countries_id`)
  - `GET /v3/locations/{id}/latest` (latest value for every sensor at a station; **one call per station per hour**, this is what the Kafka producer should use)
  - `GET /v3/sensors/{id}/hours` (hourly means, "preferred" hourly resource) and `/days`
- OpenAQ returns **pollutant concentrations, not AQI**. We must compute Indian AQI ourselves (see section 3).
- Indian stations on OpenAQ are mostly CPCB CAAQMS stations re-published. Coverage per city varies; verify each of the 15 target cities has at least one station reporting PM2.5 recently.

**Budget check:** 15 cities x 3 stations = 45 `latest` calls per hour, about 2% of the hourly limit. Safe.

### OpenAQ S3 archive (primary, backfill/history)
- Public bucket `s3://openaq-data-archive`, region `us-east-1`, **anonymous access** (`--no-sign-request`, or `anon=True` in s3fs/boto `UNSIGNED`).
- Layout: `records/csv.gz/locationid={id}/year={YYYY}/month={MM}/location-{id}-{YYYYMMDD}.csv.gz` (one gzip CSV per station per day).
- Columns: `location_id, sensor_id, location, datetime, lat, lon, parameter, unit, value`.
- **Latency: files land ~72 hours after the end of the day**, and may be patched later. So the daily Airflow job should backfill "today minus 3 days" and re-pull the last ~7 days to catch patches.
- This is the cheapest way to load months/years of history without touching the API rate limit.

### CPCB / data.gov.in (secondary, cross-check only)
- data.gov.in lists "Real time Air Quality Index from various locations" (hourly, CPCB stations, pollutants SO2, NO2, PM10, PM2.5, CO, O3). The resource page currently says **"The API for this resource does not exist"** and asks you to request one. Not dependable as a pipeline source right now.
- CPCB publishes a daily official AQI bulletin (PDF) at cpcb.nic.in. Useful to **validate our computed AQI** against the official number for a few city-days. Not worth scraping in a 5-day build.

### Ruled out
- IQAir / WAQI (aqicn.org): need tokens, terms restrict redistribution, and they use US-EPA AQI, not Indian NAQI.

## 2. Competitors and positioning
| Product | What it does | Gap AirAware fills |
|---|---|---|
| CPCB SAMEER app / CPCB dashboard | Official live AQI per station | Hard to compare cities and days, no history view |
| AQI.in, IQAir, aqicn.org | Consumer live AQI maps | Closed pipelines, mostly US-EPA scale, limited downloadable history |
| UrbanEmissions.info | Research forecasts and analysis | Research focus, not a live comparable dataset |

AirAware's angle is not "another AQI map". It is an **open, tested pipeline** that turns raw station data into clean, comparable city/day tables on the Indian AQI scale, with alerts. That is the story for interviews.

## 3. Indian National AQI (NAQI): how to compute it
Categories: Good 0-50, Satisfactory 51-100, Moderate 101-200, Poor 201-300, Very Poor 301-400, **Severe 401-500**.

Sub-index breakpoints (CPCB, concentrations in µg/m³ unless noted):

| AQI band | PM10 24h | PM2.5 24h | NO2 24h | O3 8h | CO 8h (mg/m³) | SO2 24h | NH3 24h |
|---|---|---|---|---|---|---|---|
| 0-50 | 0-50 | 0-30 | 0-40 | 0-50 | 0-1.0 | 0-40 | 0-200 |
| 51-100 | 51-100 | 31-60 | 41-80 | 51-100 | 1.1-2.0 | 41-80 | 201-400 |
| 101-200 | 101-250 | 61-90 | 81-180 | 101-168 | 2.1-10 | 81-380 | 401-800 |
| 201-300 | 251-350 | 91-120 | 181-280 | 169-208 | 10.1-17 | 381-800 | 801-1200 |
| 301-400 | 351-430 | 121-250 | 281-400 | 209-748 | 17.1-34 | 801-1600 | 1201-1800 |
| 401-500 | 430+ | 250+ | 400+ | 748+ | 34+ | 1600+ | 1800+ |

Rules: sub-index by linear interpolation inside the band; overall AQI = max sub-index; needs **at least 3 pollutants, one of which is PM2.5 or PM10**; a 24h average needs at least 16 hours of data. Cross-check the table against CPCB's AQI document before coding (verify).

Unit gotchas: OpenAQ may report CO in ppm or µg/m³ and gases in ppm/ppb at some stations. The staging model must normalise units.

## 4. Tech stack findings
- **Kafka**: run single-broker **KRaft** mode (no ZooKeeper) with the official `apache/kafka` image. Avoid Bitnami Kafka images, which Bitnami moved behind a paid/legacy catalogue in 2025.
- **Airflow**: Airflow 3.x is current; use the official docker-compose with LocalExecutor (not Celery) to save RAM.
- **dbt**: `dbt-postgres` or `dbt-duckdb`. dbt-duckdb can read Parquet straight from S3 (httpfs). Tests: built-in `not_null/unique/accepted_values` plus `dbt_utils` / `dbt_expectations` for ranges and freshness.
- **Dashboard**: Grafana has a native Postgres datasource and built-in alerting (can send the Severe alert to email/Telegram/Slack). Metabase is nicer for ad-hoc exploration but has no first-class DuckDB driver.
- **AWS free tier changed (15 Jul 2025)**: new accounts get $100 credit (+ up to $100 more) on a **Free plan that ends after 6 months or when credits run out**. S3 cost for this project is cents per month, but set a **$1 budget alert** on day 1. If your account predates July 2025, the old 12-month free tier rules apply.
- **Local resources**: Kafka + Airflow + Postgres + Grafana in Docker Compose needs roughly **6-8 GB RAM** given to Docker. Check this on your machine.

## 5. Risks
| Risk | Impact | Mitigation |
|---|---|---|
| Some target cities have no live OpenAQ station (Patna coverage in particular) | Fewer than 15 cities | Day 1 coverage check script; pick 15+ from cities that actually report |
| OpenAQ API outage / 429 | Gaps in stream | Producer backs off using rate-limit headers; Airflow archive backfill fills gaps after 72h |
| Archive 72h lag | "Today" only from stream | Design for it: stream = recent, batch = authoritative history |
| Wrong AQI maths or units | Misleading public numbers | Unit-tested AQI function; compare against CPCB bulletin for 3-5 city-days |
| Sensor glitches (negative, 9999, stuck values) | Bad summaries/false alerts | dbt range and duplicate tests; alert only on 24h-average AQI with min-hours rule |
| AWS charges after credits | Surprise bill | Budget alert, lifecycle rule, tiny data volume |
| Laptop RAM | Stack won't start | LocalExecutor, single broker, optional MinIO instead of S3 in dev |
| Kafka is overkill for hourly data | Interviewer pushback | Own it: explain the trade-off and how it scales to minute-level sensors |

## Sources
- OpenAQ rate limits: https://docs.openaq.org/using-the-api/rate-limits
- OpenAQ API key: https://docs.openaq.org/using-the-api/api-key
- OpenAQ measurements: https://docs.openaq.org/resources/measurements
- OpenAQ S3 archive: https://docs.openaq.org/aws/quick-start, https://docs.openaq.org/docs/accessing-openaq-archive-data
- data.gov.in AQI resource: https://data.gov.in/resource/real-time-air-quality-index-various-locations
- CPCB AQI bulletin example: https://cpcb.nic.in/upload/Downloads/AQI_Bulletin_20251101.pdf
- AWS Free Tier change: https://aws.amazon.com/about-aws/whats-new/2025/07/aws-free-tier-credits-month-free-plan
