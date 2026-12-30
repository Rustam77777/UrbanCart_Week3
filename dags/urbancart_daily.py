"""
UrbanCart daily sales pipeline (Week 3).

Every day at 06:00 Tashkent time, load yesterday's POS files into the warehouse, check the data
quality, publish the mart and write the daily report. Requirements: TASKS.md, T8-T10.

Tasks:   [wait_for_sales, create_tables] >> load_sales >> check_quality >> build_daily_summary >> write_report
"""
from __future__ import annotations

import datetime as dt
import json
from contextlib import closing
from pathlib import Path

import pendulum
from airflow.exceptions import AirflowFailException
from airflow.providers.standard.sensors.python import PythonSensor
from airflow.sdk import DAG, Variable, task

TZ = "Asia/Tashkent"
CONN_ID = "urbancart_dw"

DEFAULT_LANDING_DIR = "/opt/airflow/data/landing"
DEFAULT_REPORTS_DIR = "/opt/airflow/reports"
DEFAULT_MIN_STORE_SHARE = 0.8
DEFAULT_MAX_REJECT_RATE = 0.05


def _business_date(logical_date) -> dt.date:
    return pendulum.instance(logical_date).in_timezone(TZ).date() - dt.timedelta(days=1)


def _get_conn():
    from airflow.providers.postgres.hooks.postgres import PostgresHook

    return PostgresHook(postgres_conn_id=CONN_ID).get_conn()


def _wait_for_sales(**context) -> bool:
    from urbancart import files

    landing_dir = Variable.get("urbancart_landing_dir", default=DEFAULT_LANDING_DIR)
    min_share = float(Variable.get("urbancart_min_store_share", default=DEFAULT_MIN_STORE_SHARE))
    day = _business_date(context["logical_date"])
    return files.sales_ready(landing_dir, day, min_share)


with DAG(
    dag_id="urbancart_daily",
    schedule="0 6 * * *",
    start_date=pendulum.datetime(2026, 12, 2, tz=TZ),
    end_date=pendulum.datetime(2026, 12, 15, 6, 0, tz=TZ),
    catchup=True,
    max_active_runs=1,
    default_args={
        "owner": "data-team",
        "retries": 2,
        "retry_delay": dt.timedelta(minutes=5),
    },
    tags=["urbancart"],
    description="Daily POS sales ETL into the UrbanCart PostgreSQL warehouse.",
) as dag:
    wait_for_sales = PythonSensor(
        task_id="wait_for_sales",
        python_callable=_wait_for_sales,
        mode="reschedule",
        poke_interval=60 * 10,
        timeout=60 * 60 * 3,
    )

    @task(task_id="create_tables")
    def create_tables_task() -> None:
        from urbancart import warehouse

        with closing(_get_conn()) as conn:
            warehouse.create_tables(conn)

    @task(task_id="load_sales")
    def load_sales_task(**context) -> dict:
        from urbancart import files, transform, warehouse

        landing_dir = Variable.get("urbancart_landing_dir", default=DEFAULT_LANDING_DIR)
        day = _business_date(context["logical_date"])

        expected = set(files.expected_stores(landing_dir, day))
        found = files.list_sales_files(landing_dir, day)
        catalog = transform.load_catalog(landing_dir)

        batches = {
            store_id: transform.read_sales_file(path, day, catalog)
            for store_id, path in found.items()
            if store_id in expected
        }

        with closing(_get_conn()) as conn:
            warehouse.load_sales(conn, day, batches)

        return {
            "business_date": day.isoformat(),
            "stores": len(batches),
            "rows_loaded": sum(len(b.rows) for b in batches.values()),
            "rows_rejected": sum(len(b.rejects) for b in batches.values()),
            "duplicates": sum(b.duplicates for b in batches.values()),
        }

    @task(task_id="check_quality")
    def check_quality_task(**context) -> None:
        from urbancart import warehouse

        max_reject_rate = float(
            Variable.get("urbancart_max_reject_rate", default=DEFAULT_MAX_REJECT_RATE)
        )
        day = _business_date(context["logical_date"])

        with closing(_get_conn()) as conn:
            problems = warehouse.check_quality(conn, day, max_reject_rate)

        if problems:
            raise AirflowFailException(f"Quality check failed for {day.isoformat()}: {problems}")

    @task(task_id="build_daily_summary")
    def build_daily_summary_task(**context) -> None:
        from urbancart import warehouse

        day = _business_date(context["logical_date"])

        with closing(_get_conn()) as conn:
            warehouse.build_daily_summary(conn, day)

    @task(task_id="write_report")
    def write_report_task(**context) -> str:
        from urbancart import files, report

        landing_dir = Variable.get("urbancart_landing_dir", default=DEFAULT_LANDING_DIR)
        reports_dir = Variable.get("urbancart_reports_dir", default=DEFAULT_REPORTS_DIR)
        day = _business_date(context["logical_date"])

        expected = files.expected_stores(landing_dir, day)
        found = files.list_sales_files(landing_dir, day)

        with closing(_get_conn()) as conn:
            payload = report.build_report(conn, day, expected, found)

        out_dir = Path(reports_dir)
        out_dir.mkdir(parents=True, exist_ok=True)
        out_path = out_dir / f"{day.isoformat()}.json"
        out_path.write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")
        return str(out_path)

    (
        [wait_for_sales, create_tables_task()]
        >> load_sales_task()
        >> check_quality_task()
        >> build_daily_summary_task()
        >> write_report_task()
    )