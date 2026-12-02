# Airflow image for AirAware. Pinned to 3.4.0 (released 6 Nov 2026).
# The base image already ships everything the DAGs import (boto3, pyarrow, psycopg 3,
# requests, PyYAML, python-dotenv), so nothing is pip-installed over Airflow's constraint set.
# dbt gets its own virtualenv so its dependencies cannot clash with Airflow's.
FROM apache/airflow:3.4.0-python3.12
ENV PYTHONPATH=/opt/airflow/project \
    DBT_PROJECT_DIR=/opt/airflow/project/dbt/airaware \
    DBT_PROFILES_DIR=/opt/airflow/project/dbt/airaware \
    DBT_TARGET_PATH=/opt/airflow/project/dbt/airaware/target \
    DBT_LOG_PATH=/tmp/dbt-logs \
    DBT_PACKAGES_INSTALL_PATH=/opt/dbt-packages/installed \
    DBT_SEND_ANONYMOUS_USAGE_STATS=false
USER root
RUN mkdir -p /opt/dbt-venv /opt/dbt-packages && chown airflow:0 /opt/dbt-venv /opt/dbt-packages
USER airflow
RUN python -m venv /opt/dbt-venv \
 && /opt/dbt-venv/bin/pip install --no-cache-dir dbt-core==1.12.7 dbt-postgres==1.11.0
ENV PATH="${PATH}:/opt/dbt-venv/bin"
