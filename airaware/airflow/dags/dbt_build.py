"""dbt runs for AirAware.

dbt_build   runs after every successful backfill_archive run (Asset `airaware_archive`):
            dbt source freshness (report only) -> dbt build (all models and tests) -> dbt docs generate.
dbt_hourly  runs at 20 past every hour: rebuilds the models behind fct_city_aqi_hourly
            (incremental hourly readings, QC, rolling averages) so the Severe alert sees new stream data.

Both use the `dbt` pool (1 slot), so two dbt runs never write the same tables at once.
"""
from __future__ import annotations

from datetime import timedelta

import pendulum
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import Asset, dag

ARCHIVE_ASSET = Asset("airaware_archive", uri="postgres://postgres/airaware/raw/archive_readings")

# dbt lives in its own venv in the image; packages are installed on first use per container.
DBT = 'cd "$DBT_PROJECT_DIR" && { [ -d "$DBT_PACKAGES_INSTALL_PATH/dbt_utils" ] || dbt deps --quiet; } && dbt --no-use-colors'
DEFAULTS = {"owner": "airaware", "retries": 1, "retry_delay": timedelta(minutes=5), "pool": "dbt"}


@dag(
    dag_id="dbt_build",
    schedule=[ARCHIVE_ASSET],
    start_date=pendulum.datetime(2026, 11, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULTS,
    tags=["airaware", "dbt"],
    doc_md=__doc__,
)
def dbt_build():
    freshness = BashOperator(
        task_id="source_freshness",
        # Report only: stale stream data is a warning, it must not stop the archive build.
        bash_command=f"{DBT} source freshness || echo 'source freshness reported errors (see log)'",
    )
    build = BashOperator(task_id="dbt_build", bash_command=f"{DBT} build",
                         execution_timeout=timedelta(minutes=30))
    docs = BashOperator(task_id="docs_generate", bash_command=f"{DBT} docs generate")
    freshness >> build >> docs


@dag(
    dag_id="dbt_hourly",
    schedule="20 * * * *",
    start_date=pendulum.datetime(2026, 11, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULTS,
    tags=["airaware", "dbt"],
    doc_md=__doc__,
)
def dbt_hourly():
    BashOperator(task_id="build_hourly_aqi",
                 bash_command=f"{DBT} build --select +fct_city_aqi_hourly",
                 execution_timeout=timedelta(minutes=20))


dbt_build()
dbt_hourly()
