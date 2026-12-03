# Decisions log

_Decided 2 Dec 2026. NIK said "use the recommended"; the rest are defaults Claude picked and can be changed. Storage switched to real AWS S3 later the same day._

| Topic | Decision | Who | Notes |
|---|---|---|---|
| Warehouse | **Postgres** | NIK (recommended) | Native for dbt and Grafana |
| Dashboard | **Grafana** | NIK (recommended) | Built-in alerting, dashboards as code |
| Object storage | **Real AWS S3, bucket in ap-south-1 (Mumbai)** | NIK (2 Dec, AWS account created) | Local RustFS container removed from compose. A local S3-compatible store still works by setting `S3_ENDPOINT_URL` in `.env` |
| Alert channel | **Telegram bot** | Default | Free, instant on phone. Grafana contact point provisioned on Day 5; needs bot token + chat id |
| Public dashboard | **Local + screenshots in README** | Default | Grafana Cloud free tier is the upgrade path if you want it public |
| Where it runs | **Your Windows PC via Docker Desktop** | Default | ~6 GB RAM to Docker now, ~8 GB after Airflow |
| Cities | **Delhi and Patna must-have; 18 candidates more**, keep the best-covered 15+ | Default | Edit `airaware/config/target_cities.yaml` to change |
| Kafka version | apache/kafka 4.3.2 (KRaft) | Claude | Kafka 4 dropped ZooKeeper entirely |
| dbt | dbt-core 1.12.7 + dbt-postgres 1.11.0 in a venv inside the Airflow image | Claude | One dbt for DAGs and manual runs; avoids clashing with Airflow's pinned deps |
| Airflow | apache/airflow 3.4.0 (6 Nov 2026), LocalExecutor, metadata in an `airflow` DB on the same Postgres | Claude | No Celery/Redis to save RAM. UI on :8080, login admin/admin |

## Still needed from NIK
1. **AWS $1 budget alert:** set one in AWS Billing > Budgets if it is not already there.
2. ~~Telegram bot~~ Done 2 Dec: bot @Nik_air_aware_alert_bot set up, and a test notification from Grafana was delivered.
3. **CPCB bulletin check:** compare the table in Day 4 results with CPCB's daily bulletin by hand.

## Day 2 results (2 Dec 2026)
- **Checks:** Python 3.14 venv, all tests pass (46). OpenAQ key valid (HTTP 200, 60 req/min). S3 bucket in ap-south-1: head, put, get and delete all succeeded.
- **Stations:** 20 of 20 candidate cities covered, 57 stations, 339 live sensors; Delhi and Patna both have 3 stations. Visakhapatnam has 1 station, Thiruvananthapuram 2.
- **End to end:** producer `--once` sent 339 readings; consumer wrote one Parquet file (`raw/stream/date=2026-12-02/part-20261202T063906Z-0.parquet`) and 339 rows to `raw.stream_readings`, then committed offsets (lag 0). The producer and consumer also run as compose services.
- **Fixed on the way:**
  - Many CPCB stations list a retired sensor (data ending 2016-2022) next to its live replacement. The first run streamed 135 of 340 readings from retired sensors. Discovery now checks `/locations/{id}/latest` and keeps only sensors with a reading in the last 7 days.
  - Delhi and Gurugram search circles overlap, so Gurugram had picked Delhi stations. A station now belongs only to its nearest city, and stations named after the city win over satellite towns (Chandigarh no longer picks Baddi, HP).
  - `cities.yaml` was written in the Windows default encoding, which broke `µg/m³`; all file reads and writes are now UTF-8.
  - PyYAML pinned to 6.0.3 (6.0.2 has no Python 3.14 wheel).
- **Port choice:** the Postgres container is published on host port **5434**. A native PostgreSQL 18 Windows service owns 5432 and another project's container uses 5433.
- **Data latency:** OpenAQ's latest CPCB readings were about 5 hours behind real time. Some single sensors lag 1-4 days. dbt freshness tests (Day 4) should allow for this.

## Day 3 results (2 Dec 2026)
- **Airflow 3.4.0** runs from a thin custom image (`airflow/Dockerfile`). The base image already includes boto3, pyarrow, psycopg 3, PyYAML and requests, so nothing is pip-installed over Airflow's constraints. Services: init (one-shot), api-server on :8080, scheduler (LocalExecutor) and dag-processor. All healthy, and `backfill_archive` parses with no import errors.
- **DAG `backfill_archive`:** runs daily at 06:00 UTC with catchup off and 2 retries. It loads run date - 3 days plus the 7 days before it. A manual run takes `start_date`/`end_date`. There is one mapped task per date, at most 4 in parallel. It also refreshes `raw.stations` from `cities.yaml`.
- **Scheduled run (window 22-29 Nov):** green in 17 s. 387 files found and 69 missing; 57 of the missing are 29 Nov, which hasn't landed in the archive yet.
- **90-day backfill (31 Aug - 28 Nov):** green in **2 min 23 s** with no retries. 4,781 files found and 349 missing. **2,323,070 rows** were loaded; every city has 87 days of data (Visakhapatnam 86). That is 87 Parquet files, 7.4 MB in total, under `s3://airaware-india-nik/raw/archive/date=YYYY-MM-DD/readings.parquet`. `raw.archive_readings` takes 594 MB in Postgres.
- **Gap:** OpenAQ's archive has no files at all for 24-26 Oct (checked for Delhi directly), and those days aren't covered by the stream either. If they matter, the API's `/sensors/{id}/hours` endpoint could fill them later.
- **Archive quirks handled:** timestamps are local (+05:30) and converted to UTC. The file date is the IST day, so partitions follow IST. Location names carry an internal id suffix, which is stripped. A duplicate (sensor, time) keeps the last row.
- **Memory:** with everything running, AirAware uses about 2.2 GB at peak (Airflow about 1.3 GB, Kafka 0.4 GB, Postgres 0.45 GB). Docker has 7.6 GB, so roughly 5 GB is still free.
- Day 2 test fixture fixed: sensor 12234768 is pm10, not pm25.

## Day 4 results (2 Dec 2026)
- **dbt project** `airaware/dbt/airaware` has 3 staging views, 5 intermediate tables (`int_hourly_readings` is incremental with a 10-day lookback), 5 marts and 2 seeds. Output schemas are `analytics_staging`, `analytics_intermediate`, `analytics_marts` and `analytics_reference`.
- **`dbt build` in Airflow:** PASS 72, WARN 2, ERROR 0, in 37 s. The two warnings are real data issues, not bugs:
  - Daily volume is low on 8 days: 24-26 Oct (archive gap), the partial first and last days, and 3 Nov.
  - Four sensors lose more than 20% of their hours to quality checks (below).
- **Mart rows:** dim_city 20, dim_station 57, fct_city_pollutant_daily 10,670, fct_city_aqi_daily 1,647, fct_city_aqi_hourly 39,224.
- **AQI parity:** the NAQI macro matches `ingestion/aqi.py` on all 84 seeded cases (dbt test), and pytest checks the seed against Python. Python's rounding changed from `round()` (half to even) to half up, so both sides round the same way.
- **Unit fix:** OpenAQ labels CPCB CO as "ppb", but the values are mg/m³ (median 0.62; real CO is never that low in ppb). Staging relabels it before converting. NO2 and SO2 labelled ppb are converted as labelled; this still needs checking against CPCB.
- **Quality checks** (`int_hourly_readings_qc`, flagged hours are left out of every AQI):
  - A PM sensor showing the exact same hourly value for 8 or more hours is treated as stuck. Examples: Thiruvananthapuram PM2.5 stuck at 800 for 18 hours, a Chennai sensor repeating values for up to 123 hours, and Muzaffarpur copying daily values into every hour.
  - PM2.5 far above PM10 at the same station and hour is treated as a sensor fault.
  - These checks turned a false Very Poor 392 for Thiruvananthapuram into Satisfactory 84-85. Sensors losing most data: Chennai 12235531 (61%) and Muzaffarpur 12241395 / 12239610 / 12235345 (34-41%).
- **90-day history:** Good 191 / Satisfactory 736 / Moderate 576 / Poor 79 / Very Poor 56 / **Severe 9** city-days.
  - Severe days are all around Diwali (8 Nov): Delhi 4-9 and 12 Nov (peak 468 on 8 Nov), Pune 9 Nov (441, PM10), Bhopal 9 Nov (403).
  - Latest Severe hours: Delhi 13 Nov 14:30 IST, Bhopal and Pune 10 Nov 00:30, Patna 9 Nov 22:30.
  - Latest Very Poor: Delhi 28 Nov (340).
- **CPCB comparison not done.** cpcb.nic.in's TLS certificate expired on 17 Nov 2026, so the bulletin PDFs can't be fetched securely; I didn't turn off verification. `dbt/airaware/analyses/cpcb_bulletin_comparison.sql` gives our AQI for the bulletin's 4 PM IST window:

  | Date | Delhi | Lucknow | Patna | Kolkata | Mumbai |
  |---|---|---|---|---|---|
  | 28 Nov | 321 | 200 | 130 | 134 | 105 |
  | 25 Nov | 294 | 166 | 128 | 85 | 95 |
  | 20 Nov | 330 | 135 | 162 | 41 | 90 |
  | 8 Nov | 459 | 288 | 137 | 129 | 107 |

  Kolkata's 41 on 20 Nov is low for November. All three of its stations agree, so it is probably real, but check it against the bulletin.
- **Airflow:**
  - `dbt_build` runs after each archive load (Airflow Asset `airaware_archive`): freshness (report only), then build, then docs. Its run was green.
  - `dbt_hourly` runs at :20 every hour (`+fct_city_aqi_hourly`); green in 55 s.
  - A single-slot `dbt` pool stops dbt runs from overlapping.
- **Fixed on the way:** a macro syntax bug in the last band, dbt packages ending up on the Windows bind mount (now inside the image at `/opt/dbt-packages/installed`), and stray folders left by Git Bash path rewriting (removed).

## Day 5 results (2 Dec 2026)
- **Grafana is fully provisioned from files** (`airaware/grafana/provisioning/`).
  - Datasource `airaware-pg`: logs in as the read-only role `grafana_ro`, which only gets `SELECT` on `raw` and the analytics schemas; airflow-init and dbt grants create and maintain it. Health check: OK.
  - Dashboard "AirAware India", generated by `grafana/build_dashboard.py`.
  - Alert rule, Telegram contact point, message template and notification policy.
- **Dashboard** (11 panels, IST, last 90 days, multi-select `City` variable):
  - Latest AQI bar gauge and ranking table in CPCB colours.
  - Daily AQI trend, days per category, PM2.5 vs the 60 µg/m³ standard, dominant-pollutant donut.
  - Station map on OpenStreetMap tiles (Grafana's default CARTO basemap now needs an API key).
  - Data freshness, sensor-hours per day by source, QC rejection table.
  - Screenshots at 1440 px: `airaware/docs/screenshots/`.
- **Severe alert:**
  - Fires on the latest hourly AQI ≥ 401 from the last 12 h. Evaluated every 15 min with 30 min pending; one message per city, repeated every 6 h.
  - **Tested** with a temporary copy of the rule (threshold > 0, two cities), which fired for Delhi (340) and Mumbai (98). The rendered message read "SEVERE AIR QUALITY: Delhi / AQI 340 ... dominant pollutant pm25 / Since 02 Dec 2026 13:14 IST".
  - Grafana reached Telegram, which answered 404 because no bot token is set yet. The test rule was then deleted.
- **Grafana quirks fixed:**
  - A numeric Telegram chat id is turned into a number by Grafana's `$VAR` expansion, and the Telegram integration then rejects it. The grafana service now copies the provisioning files at startup and writes the values in as quoted strings.
  - `$$` escaping isn't undone in alert annotations, so the annotations use `index .Labels "city"` instead of `$labels`.
- **Right now the alert sees no recent data, and the "latest" panels show 28-29 Nov.** The archive for 29 Nov onward isn't published yet, and the stream only started on 2 Dec. The hourly AQI needs 16 of 24 hours, so it catches up about 16 hours after the stream started.
- **Telegram delivery confirmed:** the bot @Nik_air_aware_alert_bot is set up, and NIK got the Grafana test message ("SEVERE AIR QUALITY: Test City, AQI 412") on their phone at about 13:59 IST.
- **Kafka persistence fixed (3 Dec):** the apache/kafka image wrote to /tmp, so `docker compose down` wiped the topic. `KAFKA_LOG_DIRS` now points at the `kafkadata` volume. Checked: after recreating Kafka the topic, its offsets (119/107/107) and the consumer's committed position (lag 0) were all still there.
- **`.env` made explicit:** Postgres, Kafka and web-login keys added with the values in use. Containers still get the in-network hosts (postgres:5432, kafka:29092) from compose.
- **README:** Mermaid architecture, Windows from-scratch steps, ports table, trade-offs, data-quality test summary, known limitations and 8 interview Q&As.

