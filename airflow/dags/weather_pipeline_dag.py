from __future__ import annotations

from datetime import datetime,timedelta
import logging
import subprocess
import sys

from airflow import DAG
from airflow.operators.python import PythonOperator

log= logging.getLogger(__name__)

# ──────────────────────────────────────────────
# Paths inside the container (see docker-compose volumes)
# ──────────────────────────────────────────────
INGESTION_SCRIPT = "/opt/airflow/ingestion/app/extract_weather.py"
DBT_PROJECT_DIR  = "/opt/airflow/dbt/weather_dbt"
DBT_PROFILES_DIR = "/opt/airflow/dbt/weather_dbt"

# ──────────────────────────────────────────────
# Task 1 — Extract: fetch weather & upload to S3
# ──────────────────────────────────────────────
def extract():
    log.info("Starting weather extraction...")
    result = subprocess.run([sys.executable, INGESTION_SCRIPT], capture_output=True, text=True,)

    if result.stdout:
        log.info("STDOUT:\n%s", result.stdout)

    if result.stderr:
        log.info("STDERR:\n%s", result.stderr)

    if result.returncode != 0:
        raise Exception(f"extract_weather.py failed with exit code {result.returncode}")

    log.info("Extraction finished successfully.")
# ──────────────────────────────────────────────
# Task 2 — dbt run: staging + marts
# ──────────────────────────────────────────────
def dbt_run():
    logging.info("Running dbt models...")
    result = subprocess.run(
        [
            "dbt", "run",
            "--project-dir", DBT_PROJECT_DIR,
            "--profiles-dir", DBT_PROFILES_DIR,
        ],
        capture_output=True,
        text=True,
    )

    if result.stdout:
        log.info("dbt run output:\n%s", result.stdout)
    if result.stderr:
        log.warning("dbt run stderr:\n%s", result.stderr)
    if result.returncode != 0:
        raise RuntimeError(
            f"dbt run failed with exit code {result.returncode}"
        )
    log.info("dbt run finished successfully.")

# ──────────────────────────────────────────────
# Task 3 — dbt test: validate data quality
# ──────────────────────────────────────────────

def dbt_test():
    log.info("Running dbt tests...")
    result = subprocess.run(
        [
            "dbt", "test",
            "--project-dir", DBT_PROJECT_DIR,
            "--profiles-dir", DBT_PROFILES_DIR,
        ],
        capture_output=True,
        text=True,
    )
    if result.stdout:
        log.info("dbt test output:\n%s", result.stdout)
    if result.stderr:
        log.warning("dbt test stderr:\n%s", result.stderr)
    if result.returncode != 0:
        raise RuntimeError(
            f"dbt test failed with exit code {result.returncode}"
        )
    log.info("dbt test finished successfully.")


# ──────────────────────────────────────────────
# DAG definition
# ──────────────────────────────────────────────
default_args = {
    "owner": "airflow",
    "retries": 3,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": False,
    "email_on_retry": False,
}

with DAG(
        dag_id="weather_pipeline",
        description="Extract weather from OpenWeather API → S3 → dbt (DuckDB)",
        start_date=datetime(2026, 1, 1),
        schedule="@hourly",
        catchup=False,
        default_args=default_args,
        tags=["weather", "production"],
) as dag:
    t_extract = PythonOperator(
        task_id="extract",
        python_callable=extract,
    )

    t_dbt_run = PythonOperator(
        task_id="dbt_run",
        python_callable=dbt_run,
    )

    t_dbt_test = PythonOperator(
        task_id="dbt_test",
        python_callable=dbt_test,
    )

    # extract → dbt_run → dbt_test
    t_extract >> t_dbt_run >> t_dbt_test
