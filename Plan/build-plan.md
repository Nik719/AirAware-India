# AirAware India: Build plan (5 days)

Research behind this plan: [../Research/research-notes.md](../Research/research-notes.md)

## Architecture

```
OpenAQ API v3 ──(hourly, /locations/{id}/latest)──> Python producer ──> Kafka topic `aq.raw.readings`
                                                                             │
                                                         Python consumer ────┤──> S3 raw/stream/ (Parquet, partitioned by date)
                                                                             └──> Postgres raw.stream_readings (for "now" views)
OpenAQ S3 archive ──(Airflow daily DAG, D-3..D-10 re-pull)──> S3 raw/archive/ (Parquet) ──> Postgres raw.archive_readings
                                                                             │
                                                     dbt (staging -> intermediate -> marts) + tests
                                                                             │
                                             Grafana dashboard + Grafana alert (city 24h AQI >= 401 "Severe")
```

Stream gives the last ~72 hours; the archive batch is the authoritative history. dbt unions both and de-duplicates on (sensor_id, hour), preferring archive rows.

## Repository layout (all inside `AirAware India/airaware/`)
```
airaware/
  docker-compose.yml        # kafka (KRaft), postgres, airflow (LocalExecutor), grafana
  .env.example              # OPENAQ_API_KEY, AWS keys, S3 bucket, alert target
  config/cities.yaml        # city -> OpenAQ location ids (generated on Day 1)
  ingestion/
    producer.py             # polls OpenAQ latest, publishes JSON to Kafka, respects rate-limit headers
    consumer.py             # batches messages -> Parquet on S3 + Postgres raw table
    discover_stations.py    # finds Indian stations, writes cities.yaml
  airflow/dags/
    backfill_archive.py     # daily: pull archive csv.gz -> Parquet on S3 -> Postgres
    dbt_build.py            # runs dbt build after backfill
  dbt/airaware/
    models/staging/         # stg_readings (units normalised, types cast)
    models/intermediate/    # int_hourly_readings (dedup), int_pollutant_averages (24h/8h rolling)
    models/marts/           # dim_city, dim_station, fct_city_pollutant_daily, fct_city_aqi_daily, fct_city_aqi_hourly
    macros/naqi_subindex.sql
    tests/                  # singular tests
  grafana/provisioning/     # datasource + dashboard JSON + alert rule as code
  tests/                    # pytest: AQI maths, producer parsing
  README.md                 # architecture diagram, how to run, design trade-offs
```

## Data model (marts)
- `dim_city` (city, state, lat, lon, station_count)
- `dim_station` (location_id, name, city, lat, lon, first_seen, last_seen)
- `fct_city_pollutant_daily` (city, date, pollutant, avg, min, max, hours_covered)
- `fct_city_aqi_daily` (city, date, aqi, category, dominant_pollutant, pollutants_used)
- `fct_city_aqi_hourly` (city, hour, rolling AQI) used by the alert and the "now" panels

## Data-quality tests (dbt)
- Missing stations: every station in `dim_station` reported in the last 6 hours (freshness / custom test, warn severity)
- Duplicates: `unique` on (sensor_id, datetime_hour) in `int_hourly_readings`
- Impossible values: concentration >= 0 and below sane caps (e.g. PM2.5 < 1,500 µg/m³); `accepted_values` on pollutant and unit
- AQI rules: AQI between 0 and 500; category matches AQI band; daily AQI only when at least 3 pollutants incl. PM and at least 16 hours
- Volume: row count per day within expected range (dbt_utils / dbt_expectations)

## Day-by-day
**Day 1: Foundations and data check**
- Get OpenAQ API key, set up AWS (S3 bucket, IAM user with bucket-only policy, $1 budget alert)
- `discover_stations.py`: list Indian stations, pick 15+ cities with live PM2.5, write `cities.yaml`
- docker-compose with Postgres + Kafka (KRaft) running; repo skeleton; `.env`
- Done when: coverage table of cities/stations exists and `docker compose up` is green

**Day 2: Streaming path**
- Producer (hourly loop, backoff on 429), consumer (micro-batch to Parquet on S3 + Postgres)
- AQI function in Python with pytest against the CPCB table
- Done when: one hour of readings for all cities lands in S3 and Postgres

**Day 3: Batch path**
- Airflow up; `backfill_archive` DAG with date param, idempotent writes (overwrite partition), re-pulls last 7 days
- Backfill ~90 days of history
- Done when: DAG runs green for a date range, Parquet partitions in S3

**Day 4: dbt models and tests**
- staging, intermediate, marts, NAQI macro; tests above; `dbt docs generate`
- `dbt_build` DAG chained after backfill
- Validate computed AQI against CPCB bulletin for 3-5 city-days
- Done when: `dbt build` passes and AQI is within a sensible margin of CPCB

**Day 5: Dashboard, alert, polish**
- Grafana: city ranking today, 90-day trend per city, pollutant breakdown, data-freshness panel
- Alert rule: city hourly rolling AQI >= 401 sends to chosen channel; test with a forced value
- README with diagram, trade-offs (why Kafka, why 72h lag design), screenshots; optional public sharing
- Done when: a stranger can clone, add keys and run it from the README

## Decisions
Settled on 2 Dec 2026, see [decisions.md](decisions.md). Raw data lands in real AWS S3 (ap-south-1).
