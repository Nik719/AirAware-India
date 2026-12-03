# AirAware India

Hourly air-quality pipeline for 20 Indian cities: OpenAQ → Kafka → S3 (Parquet) → Postgres → dbt → Grafana. It sends a Telegram alert when a city reaches **Severe** on India's National AQI.

![AirAware India dashboard](airaware/docs/screenshots/dashboard-top.png)

Plan: [../Plan/build-plan.md](../Plan/build-plan.md) · Decisions log: [../Plan/decisions.md](../Plan/decisions.md) · Research: [../Research/research-notes.md](../Research/research-notes.md)

## Status
| Day | Scope | State |
|---|---|---|
| 1 | Local stack, station discovery, AQI maths | Done: 20/20 cities, 57 stations, real S3 verified |
| 2 | Kafka producer and consumer | Done (2 Dec): 339 readings from all 20 cities landed in S3 and Postgres |
| 3 | Airflow archive backfill | Done (2 Dec): 90 days (31 Aug - 28 Nov), 2.32 M rows, 20 cities, run took 2.5 min |
| 4 | dbt models and data tests | Done (2 Dec): 11 models, 62 tests (0 errors), AQI parity with Python on 84 cases |
| 5 | Grafana dashboard, Telegram alert, polish | Done (2 Dec): 11-panel dashboard and Severe alert, both provisioned as code; Telegram delivery confirmed on a phone (2 Dec, 13:59 IST) |

## Architecture

```mermaid
flowchart LR
    subgraph OpenAQ
        API["OpenAQ v3 API<br/>latest readings"]
        ARC["openaq-data-archive<br/>(public S3, ~72 h late)"]
    end
    subgraph Docker["Docker Compose (this PC)"]
        P[producer<br/>hourly poll] --> K[(Kafka<br/>aq.raw.readings)]
        K --> C[consumer<br/>micro-batches]
        AF["Airflow 3<br/>backfill_archive · dbt_build · dbt_hourly"]
        PG[(Postgres<br/>raw → analytics_*)]
        DBT[dbt<br/>staging → marts, 62 tests]
        G[Grafana<br/>dashboard + alert rule]
    end
    S3[(AWS S3 ap-south-1<br/>raw/stream, raw/archive Parquet)]
    TG[Telegram]

    API --> P
    C --> S3
    C --> PG
    ARC --> AF
    AF --> S3
    AF --> PG
    AF -- runs --> DBT
    DBT --> PG
    PG -- read-only role --> G
    G -- AQI ≥ 401 --> TG
```

Stream path: the producer polls OpenAQ every hour, Kafka buffers, and the consumer writes Parquet to S3 and upserts `raw.stream_readings`.
Batch path: Airflow loads OpenAQ's daily archive into S3 and `raw.archive_readings`; this is the authoritative history.
dbt merges both (archive wins), applies quality checks and computes the Indian AQI. Grafana reads the marts through a read-only role.

## Run it from scratch (Windows)
You need:
- Windows 10/11 with Docker Desktop (WSL 2 backend) and about 8 GB RAM given to it.
- Python 3.11+ (tested on 3.14).
- An OpenAQ API key (free, explore.openaq.org).
- An AWS account with an S3 bucket in ap-south-1 and an IAM user that can read and write it.

```powershell
cd "AirAware India\airaware"
copy .env.example .env                  # fill in OPENAQ_API_KEY, S3_BUCKET, AWS keys (Telegram optional)
python -m venv .venv
.venv\Scripts\activate
pip install -r requirements.txt
python -m pytest -q                     # 53 tests: AQI maths, station picking, producer/consumer/archive logic
python -m ingestion.discover_stations   # writes config/cities.yaml (~200 API calls, ~2 min)
docker compose up -d --build            # Postgres, Kafka, Airflow, Grafana, producer, consumer (first build ~5 min)
docker compose ps                       # wait until everything shows "healthy"/"running"
```

Then load history and build the models:

```powershell
docker compose exec airflow-scheduler airflow dags unpause backfill_archive
docker compose exec airflow-scheduler airflow dags unpause dbt_build
docker compose exec airflow-scheduler airflow dags unpause dbt_hourly
docker compose exec airflow-scheduler airflow dags trigger backfill_archive --conf '{"start_date": "2026-08-31", "end_date": "2026-11-28"}'
```

The 90-day backfill takes about 3 minutes. When it finishes, `dbt_build` runs automatically (about 1 minute). Then open Grafana: **Dashboards → AirAware → AirAware India**.

Compose reads `airaware/.env` (and `../.env` if present). Nothing in `.env` is baked into images.

### Ports and logins
| Service | URL / port | Login |
|---|---|---|
| Grafana | http://localhost:3000 | admin / `GRAFANA_ADMIN_PASSWORD` (default `admin`) |
| Airflow | http://localhost:8080 | admin / `AIRFLOW_ADMIN_PASSWORD` (default `admin`) |
| Postgres | localhost:5434 | `airaware` / `airaware`. Host port 5434 because 5432 and 5433 were taken on the dev PC; change `POSTGRES_HOST_PORT` |
| Kafka | localhost:9092 (inside compose: `kafka:29092`) | none |
| S3 | AWS console, bucket in ap-south-1 | IAM user from `.env` |

## Dashboard
`grafana/build_dashboard.py` generates `grafana/dashboards/airaware-india.json`, and Grafana loads it at startup. Datasource, dashboard, alert rule, contact point and notification policy are all provisioned from `grafana/provisioning/`; nothing is clicked together by hand. The layout is built for a 1440 px laptop screen.

| Panel | What it shows |
|---|---|
| Latest AQI by city / City ranking | Latest valid hourly AQI per city in CPCB colours, plus category, dominant pollutant, pollutants used, time (IST) and age |
| Daily AQI per city | 90-day daily AQI with category bands; `City` variable is multi-select |
| Days per AQI category | Stacked count of Good … Severe days per city |
| PM2.5 daily average | Against the 24 h standard of 60 µg/m³ |
| Dominant pollutant | Share of city-days each pollutant drove the AQI |
| Stations map | All 57 stations, coloured by their city's latest AQI (OpenStreetMap tiles) |
| Data freshness | Stations per city, silent stations, last stream reading, last archive hour |
| Sensor-hours per day | Archive vs stream volume; dips show missing upstream data |
| Data quality | Sensors losing more than 5% of hours to QC |

CPCB colours: Good #009865, Satisfactory #84CF33, Moderate #FFFF00, Poor #FF9933, Very Poor #FF0000, Severe #C00000.

Full dashboard: [docs/screenshots/dashboard-full.png](docs/screenshots/dashboard-full.png) · Alert rule: [docs/screenshots/alert-rule.png](docs/screenshots/alert-rule.png)

To regenerate the screenshots (uses the Edge already installed on Windows): `pip install playwright` then `python grafana/screenshots.py`.

## Severe alert (Telegram)
How the rule works (`grafana/provisioning/alerting/airaware.yaml`):
- **Data:** each city's latest hourly AQI from `analytics_marts.fct_city_aqi_hourly`, only if it is from the last 12 hours.
- **Fires:** when AQI ≥ 401 (Severe). Evaluated every 15 min, with a 30 min pending period, so one bad hour doesn't page anyone.
- **Grouping:** one notification per city. Repeats every 6 h while the city stays Severe, and sends a "resolved" message when it drops.
- **Message (example):**

  ```
  SEVERE AIR QUALITY: Delhi
  AQI 468 (Severe is 401+), dominant pollutant pm25
  Since 08 Nov 2026 16:00 IST
  ```

Turn on delivery:
1. In Telegram, open **@BotFather**, send `/newbot` and follow the prompts. Copy the token it gives you.
2. Send any message to your new bot, then open `https://api.telegram.org/bot<TOKEN>/getUpdates` in a browser and copy `result[0].message.chat.id`. For a group, add the bot to the group and use the group's id (it starts with `-`).
3. Put both values in `airaware/.env`:

   ```
   TELEGRAM_BOT_TOKEN=...
   TELEGRAM_CHAT_ID=...
   ```

4. Run `docker compose up -d grafana`.
5. Test it: **Alerting → Contact points → telegram-airaware → Test**.

Until these are set, the contact point exists but sends fail. Grafana logs `404 Not Found` from Telegram.

## Streaming (Day 2)
`docker compose up -d` also starts `producer` (polls OpenAQ every hour, one call per station) and
`consumer` (micro-batches to S3 and Postgres). To run them by hand instead:

```powershell
docker compose stop producer consumer
python -m ingestion.producer --once                  # one poll of all stations
python -m ingestion.consumer --exit-when-idle 60     # flush, commit, exit when quiet
```

Each consumer batch (500 messages or 30 s) becomes one Parquet file at
`s3://<bucket>/raw/stream/date=YYYY-MM-DD/part-<utc-ts>-<first-offset>.parquet` plus rows in
`raw.stream_readings`. Kafka offsets are committed only after both succeed.
The producer remembers the newest reading sent per sensor in `data/producer_state.json`, so
a station that has not updated sends nothing.

## Archive backfill (Day 3)
The `backfill_archive` DAG runs daily at 06:00 UTC. It loads the run date minus 3 days (the archive lands about 72 h late) and re-pulls the 7 days before that to pick up late patches.

For each date it:
- reads one gzip CSV per station from the public `openaq-data-archive` bucket;
- keeps only the sensors in `config/cities.yaml`;
- writes `s3://<bucket>/raw/archive/date=YYYY-MM-DD/readings.parquet`, overwritten on re-run;
- upserts `raw.archive_readings` and refreshes `raw.stations`.

Load a range from the Airflow UI (*Trigger DAG* with `start_date` / `end_date`), or run `python -m ingestion.archive --start 2026-11-20 --end 2026-11-28` without Airflow.

## dbt models and tests (Day 4)
dbt 1.12.7 with dbt-postgres 1.11.0 lives in its own virtualenv inside the Airflow image, so the DAGs and you run the same dbt. Project: `dbt/airaware`.

```
raw.archive_readings ─┐                                                    ┌─ fct_city_pollutant_daily ─ fct_city_aqi_daily
raw.stream_readings ──┼─ stg_* ─ int_hourly_readings ─ int_hourly_readings_qc ─ int_city_pollutant_hourly ─┤
raw.stations ─────────┘   (units)   (archive wins)       (stuck / PM2.5>PM10)        (city mean)            └─ int_pollutant_rolling ─ fct_city_aqi_hourly
```

When it runs:
- **`dbt_build`** runs after every successful `backfill_archive` (Airflow Asset): source freshness (report only), then `dbt build`, then `dbt docs generate`.
- **`dbt_hourly`** runs at 20 past every hour: `dbt build --select +fct_city_aqi_hourly`.
- Both share a single-slot `dbt` pool, so they never run at the same time.

By hand: `docker compose exec airflow-scheduler bash -c 'cd $DBT_PROJECT_DIR && dbt build'`.

### Data-quality tests
`dbt build` runs 62 tests. The last green run had 0 errors and 2 warnings; both warnings are real upstream data issues.

| Area | Tests |
|---|---|
| Keys | `unique` / `not_null` on every model's grain (sensor-hour, city-hour, city-day, station) |
| Domains | `accepted_values` for pollutant, category and source; AQI between 0 and 500; every AQI uses 3+ pollutants including PM; readings within plausible caps |
| AQI correctness | Seed `naqi_parity_cases` (84 cases): the SQL macro must equal `ingestion/aqi.py` (pytest checks the same seed); each AQI must sit in its category's band |
| Referential | Every station maps to a city in the `cities` seed; mart cities exist in `dim_city` |
| Freshness | `raw.stream_readings` warns at 12 h, errors at 48 h |
| Volume / health (warn) | Daily row volume, stations reporting in the last 7 days, sensors losing more than 20% of hours to QC |
| QC rules | PM sensors stuck on the same value for 8+ hours, and PM2.5 more than 1.5× PM10 (and 20 µg/m³ above it), are excluded from AQI |

## Design trade-offs
- **Kafka for hourly data is more than the volume needs.** About 60 stations × 7 pollutants an hour fits in a cron job. Kafka is here so ingestion and storage are decoupled: the consumer can be down, replay, or gain a second sink without touching the producer. It costs about 400 MB RAM in KRaft mode, and Zookeeper isn't needed.
- **Stream vs archive.** OpenAQ's archive is complete but lands about 72 h late; the live API is current (about 5 h behind real time) but has gaps. The stream drives "now" and the alert, and the archive overwrites it as the source of truth. dbt keeps one row per sensor-hour and prefers archive rows.
- **Indian NAQI, not US AQI.** Indian readers know CPCB categories, and the US EPA scale rates the same air very differently. A US "Unhealthy" at PM2.5 60 is "Satisfactory" on NAQI. NAQI uses 24 h averages (8 h for O3/CO), needs at least 16 of 24 hours, and needs 3+ pollutants including PM10 or PM2.5. One Python module and one dbt macro implement it, and they are kept equal by a shared test seed.
- **At-least-once plus idempotent writes.** The consumer commits Kafka offsets only after both S3 and Postgres succeed. A crash means replay, not loss, and replays are harmless: Postgres has a primary key on (sensor, time) and the archive upserts. The only cost is a possible duplicate Parquet file, which dbt de-duplicates. Exactly-once would need Kafka transactions plus a transactional sink, which isn't worth it here.
- **AWS cost.** Only the raw Parquet lands in S3: a few MB a day in ap-south-1, under $0.01/month for storage plus pennies of requests. Reading the OpenAQ archive in us-east-1 is anonymous and free for us. Compute runs on the laptop. Set a $1 AWS budget alert to be safe.
- **Lean Airflow.** LocalExecutor (no Celery or Redis), one api-server worker, metadata in a separate database on the same Postgres. About 1.3 GB of RAM.
- **Grafana as code.** The dashboard JSON is generated from Python, so panels share one colour scale and query style. Grafana reads Postgres through a `grafana_ro` role that can only `SELECT`.

## Known limitations
- **Archive gap 24-26 Oct.** OpenAQ's archive has little data for these days, so daily AQI is missing or based on few hours (the dbt volume test warns).
- **About 5 h lag.** CPCB data reaches OpenAQ about 5 hours late, so "latest" means about 5 h ago. Panels show the reading time and its age.
- **Gap until the stream fills.** The stream started on 2 Dec and the archive currently ends on 28 Nov (29 Nov and later aren't published yet). The hourly AQI therefore needs about 16 hours of stream data before "latest" moves past 28 Nov, and until then the alert sees no recent data (state Normal, by design).
- **Station subset.** Up to 3 CPCB stations per city (57 in total), picked for PM2.5 coverage, so a city figure is a mean of those stations, not CPCB's full city network. Visakhapatnam has 1 station.
- **Not yet checked against CPCB's bulletin.** cpcb.nic.in's certificate has expired, so the comparison is left as a manual check (`dbt/airaware/analyses/cpcb_bulletin_comparison.sql`).
- **Single machine.** Kafka has one broker and replication factor 1. Postgres has no backups beyond the Docker volume.

## Interview Q&A
**Why Kafka for data that arrives hourly?**
For decoupling and replay, not throughput. The producer doesn't care whether S3 or Postgres is up; offsets give a durable checkpoint, and adding a consumer (say, a real-time alert service) needs no producer change. At this volume a cron job would work too, and I'd say so.

**How do you avoid duplicates with at-least-once delivery?**
Every write is idempotent. Postgres has a primary key on sensor and hour with `ON CONFLICT`. The archive upserts, and each date's Parquet file is overwritten. Offsets are committed only after both sinks succeed. dbt keeps one row per sensor-hour, preferring archive over stream.

**How did you make sure your AQI is correct?**
One reference implementation in Python with unit tests from the CPCB breakpoint table, plus a dbt macro that must match it. An 84-case seed is tested against both. The two disagreed on rounding (Python rounds half to even), so I switched to half up. A dbt test also checks every AQI falls inside its category's band.

**What was the nastiest data-quality problem?**
Stuck sensors. Thiruvananthapuram reported PM2.5 = 800 for 18 hours, which made a clean city look Very Poor (392). A rule that flags 8+ identical PM hours fixed it (Satisfactory 84). Also, OpenAQ labels CPCB CO as ppb when the numbers are clearly mg/m³, and many stations list retired sensors next to live ones.

**Why is the alert on a rolling AQI with a pending period?**
NAQI is defined on 24 h averages, so alerting on one hourly spike would contradict the index and be noisy. Evaluating every 15 min with 30 min pending, one message per city, and a 6 h repeat keeps it useful rather than spammy.

**How does history get corrected after the fact?**
The daily DAG re-pulls a 7-day window behind D-3, so late archive patches overwrite earlier loads. `int_hourly_readings` is incremental with a 10-day lookback and delete+insert, so dbt picks up those corrections.

**What would you change for production?**
- Managed Kafka (MSK) or drop Kafka for a queue.
- RDS Postgres with backups.
- Airflow on MWAA or Astronomer.
- Secrets in AWS Secrets Manager instead of `.env`.
- More stations per city with CPCB's own city averaging.
- Alert routing per city/subscriber.
- An S3 lifecycle rule moving raw Parquet to Glacier after 90 days.

**How would you scale to all ~900 CPCB stations?**
The producer is one API call per station, so I'd use OpenAQ's bulk endpoints and spread calls under the rate limit. Kafka partitions by station, and more consumer instances are just another replica. The archive load is already parallel per date and per file.

## Layout
```
config/target_cities.yaml        candidate cities (20, incl. spares)
config/cities.yaml               generated: chosen stations and live sensor ids per city
ingestion/                       OpenAQ client, discovery, producer, consumer, archive loader, NAQI (aqi.py)
airflow/Dockerfile               Airflow 3.4.0 image (LocalExecutor) with dbt in its own venv
airflow/dags/                    backfill_archive, dbt_build, dbt_hourly
dbt/airaware/                    dbt project: staging, intermediate, marts, NAQI macros, tests, seeds
grafana/build_dashboard.py       generates grafana/dashboards/airaware-india.json
grafana/provisioning/            datasource, dashboard provider, alert rule + Telegram contact point
grafana/screenshots.py           regenerates docs/screenshots/
infra/postgres/init.sql          raw schema and tables
tests/                           pytest (fixtures: latest_sample.json, archive_sample.csv.gz)
Dockerfile                       image for the producer and consumer services
```

## Other notes
- **Live sensors only.** Many CPCB stations list a retired sensor next to its replacement for the same pollutant, and `/locations` doesn't say which is live. Discovery checks each shortlisted station's latest readings and keeps only sensors still reporting. Each station also belongs only to its nearest city, since the Delhi and Gurugram search circles overlap.
- **Archive dates are local days.** OpenAQ names archive files by the station's local (IST) date, so `date=` partitions follow IST while `measured_at` is stored in UTC.
- **Any S3-compatible store works.** Set `S3_ENDPOINT_URL` and its keys in `.env` to use MinIO or RustFS instead of AWS.
- **Grafana and Telegram chat ids.** Grafana's `$VAR` expansion turns a numeric chat id into a number, which its Telegram integration rejects. The grafana service therefore writes the Telegram values into a copy of the provisioning files at startup, as quoted strings.
