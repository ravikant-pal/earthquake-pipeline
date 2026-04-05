"""
earthquake_pipeline.py — Airflow DAG for hourly USGS earthquake ingestion.

DAG structure (two tasks in sequence):

  ingest_raw  →  aggregate_analytical

  ingest_raw:
    Calls fetch_earthquakes.run_ingestion() — fetches the USGS hourly
    GeoJSON feed and bulk-inserts into earthquakes_raw.

  aggregate_analytical:
    Calls the upsert_analytical(p_date) SQL procedure to aggregate
    yesterday's and today's raw rows into earthquakes_analytical
    (magnitude bins, counts, centroids).
    Runs for both dates because a midnight run might catch late events
    from the previous day.

Schedule: every hour  (@hourly  =  "0 * * * *")
Start:    2026-04-01  (adjust to your desired backfill start)

Retry policy: 3 retries, 5-minute delay — handles transient USGS API blips.
"""

from __future__ import annotations

import logging
import os
import sys
from datetime import date, datetime, timedelta, timezone

from airflow import DAG
from airflow.operators.python import PythonOperator

log = logging.getLogger(__name__)

# ── Default task arguments ────────────────────────────────────────────────────
default_args = {
    "owner": "airflow",
    "retries": 3,
    "retry_delay": timedelta(minutes=5),
    "retry_exponential_backoff": False,
    "email_on_failure": False,   # set to True + add email conn if you want alerts
    "email_on_retry": False,
}

# ── Task 1: ingest raw events ─────────────────────────────────────────────────
def task_ingest_raw(**context):
    """
    Fetch the USGS hourly feed and insert into earthquakes_raw.
    Pushes a summary dict to XCom so downstream tasks / logs can inspect it.
    """
    # Airflow mounts ./scripts to /opt/airflow/scripts inside the container
    sys.path.insert(0, "/opt/airflow/scripts")
    from fetch_earthquakes import run_ingestion

    summary = run_ingestion()

    # Push to XCom — visible in Airflow UI under task instance > XCom
    context["ti"].xcom_push(key="ingestion_summary", value=summary)
    log.info("Ingestion complete: %s", summary)
    return summary


# ── Task 2: aggregate into analytical table ───────────────────────────────────
def task_aggregate_analytical(**context):
    """
    Upsert daily magnitude-bin aggregates into earthquakes_analytical.

    Runs for today AND yesterday to catch late-arriving events that were
    recorded after the previous midnight run finished.
    """
    sys.path.insert(0, "/opt/airflow/scripts")
    from db import get_connection

    # Dates to aggregate: yesterday + today (UTC)
    today = date.today()
    yesterday = today - timedelta(days=1)
    dates_to_process = [yesterday, today]

    conn = get_connection()
    try:
        with conn.cursor() as cur:
            for d in dates_to_process:
                log.info("Aggregating analytical table for %s", d)
                cur.execute("CALL upsert_analytical(%s);", (d,))
                log.info("  upsert_analytical(%s) done", d)
        conn.commit()
    finally:
        conn.close()

    log.info("Aggregation complete for dates: %s", dates_to_process)
    return {"aggregated_dates": [str(d) for d in dates_to_process]}


# ── DAG definition ────────────────────────────────────────────────────────────
with DAG(
    dag_id="earthquake_pipeline",
    description="Hourly USGS earthquake feed → PostgreSQL raw + analytical",
    default_args=default_args,
    schedule_interval="@hourly",          # every hour on the hour
    start_date=datetime(2026, 4, 1, tzinfo=timezone.utc),
    catchup=False,                        # don't backfill missed runs on first deploy
    max_active_runs=1,                    # prevent overlapping runs
    tags=["earthquakes", "usgs", "etl"],
) as dag:

    ingest_raw = PythonOperator(
        task_id="ingest_raw",
        python_callable=task_ingest_raw,
    )

    aggregate_analytical = PythonOperator(
        task_id="aggregate_analytical",
        python_callable=task_aggregate_analytical,
    )

    # Task dependency: ingest must succeed before aggregation runs
    ingest_raw >> aggregate_analytical