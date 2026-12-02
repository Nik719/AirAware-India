"""Daily load of the OpenAQ S3 archive into our S3 bucket (Parquet) and raw.archive_readings.

Scheduled run (06:00 UTC): loads run date - 3 days (archive lands ~72h late) and re-pulls the
7 days before it to pick up late patches. Every date overwrites its own Parquet file and upserts
its rows, so re-running any date is safe.

Manual range: trigger with params, e.g. {"start_date": "2026-09-01", "end_date": "2026-11-28"}.
One mapped task per date, at most 4 dates in parallel.
"""
from __future__ import annotations

import logging
from datetime import date, timedelta

import pendulum
from airflow.sdk import Asset, Param, dag, get_current_context, task

# dbt_build (dbt_build.py) is scheduled on this asset: it runs after every successful load.
ARCHIVE_ASSET = Asset("airaware_archive", uri="postgres://postgres/airaware/raw/archive_readings")

log = logging.getLogger(__name__)


@dag(
    dag_id="backfill_archive",
    schedule="0 6 * * *",
    start_date=pendulum.datetime(2026, 11, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=5), "owner": "airaware"},
    params={
        "start_date": Param(None, type=["null", "string"], format="date",
                            description="First date to load (YYYY-MM-DD). Leave empty for the daily window."),
        "end_date": Param(None, type=["null", "string"], format="date",
                          description="Last date to load (YYYY-MM-DD). Defaults to start_date."),
    },
    tags=["airaware", "batch"],
    doc_md=__doc__,
)
def backfill_archive():

    @task
    def sync_stations() -> int:
        import psycopg

        from ingestion.archive import sync_stations as sync
        from ingestion.settings import get_settings
        settings = get_settings()
        with psycopg.connect(settings.pg_dsn) as conn:
            return sync(settings, conn)

    @task
    def plan_dates() -> list[str]:
        from ingestion.archive import backfill_window, date_range
        ctx = get_current_context()
        params = ctx["params"]
        if params.get("start_date") or params.get("end_date"):
            start = date.fromisoformat(params.get("start_date") or params["end_date"])
            end = date.fromisoformat(params.get("end_date") or params["start_date"])
            days = date_range(start, end)
        else:
            run_at = ctx.get("logical_date") or ctx.get("data_interval_end") or pendulum.now("UTC")
            days = backfill_window(run_at.date())
        log.info("Dates to load: %s .. %s (%d)", days[0], days[-1], len(days))
        return [d.isoformat() for d in days]

    @task(max_active_tis_per_dagrun=4)
    def load_day(day: str) -> dict:
        from ingestion.archive import load_day as load
        return load(date.fromisoformat(day))

    @task(outlets=[ARCHIVE_ASSET])
    def summarise(results: list[dict]) -> dict:
        results = list(results)
        total = {
            "dates": len(results),
            "files_found": sum(r["files_found"] for r in results),
            "files_missing": sum(r["files_missing"] for r in results),
            "rows": sum(r["rows"] for r in results),
            "dates_without_data": sorted(r["date"] for r in results if not r["rows"]),
        }
        log.info("Backfill summary: %s", total)
        return total

    loaded = load_day.expand(day=plan_dates())
    sync_stations() >> loaded
    summarise(loaded)


backfill_archive()
