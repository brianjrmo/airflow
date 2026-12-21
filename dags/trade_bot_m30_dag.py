"""
M30 OANDA trade bot — one strategy cycle per instrument (Mon–Fri, New York).

Schedule: every 30 minutes at :00 and :30, Monday through Friday, in
``America/New_York`` (EST/EDT). DAG ``trade_bot_m30`` runs ``trading_cycle`` for
each configured pair (default EUR_USD, GBP_USD, AUD_USD) at granularity M30.

Requires on Airflow workers:
  - Volume: WORKFLOW_DIR → /opt/airflow/workflow (see ~/airflow/docker-compose.yaml)
  - Package: ``oanda`` on PYTHONPATH (workflow root); callable
    ``oanda.airflow_tasks.trading_cycle`` → ``Order.for_instrument`` / ``execute``
  - Config: ``workflow/oanda/config/trading_config.json`` (per-instrument models, risk)
  - Artifacts: NAS models via volume ``OANDA_ARTIFACTS_DIR`` → ``/opt/airflow/oanda-data`` (``OANDA_DATA_ROOT``)
  - Secrets: ``workflow/oanda/.env`` or env vars ``OANDA_*``, ``DATABASE_URL``

OHLCV backfill is a separate DAG (``oanda_ohlcv_daily``); not this pipeline.
"""

from __future__ import annotations

import os
import sys
from pathlib import Path

import pendulum
from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.timetables.trigger import CronTriggerTimetable

_WORKFLOW_ROOT = Path(os.environ.get("WORKFLOW_ROOT", "/opt/airflow/workflow"))
if _WORKFLOW_ROOT.is_dir() and str(_WORKFLOW_ROOT) not in sys.path:
    sys.path.insert(0, str(_WORKFLOW_ROOT))

from oanda.lib.airflow_tasks import trading_cycle  # noqa: E402
from oanda.lib.Helper import NOTIFICATION_EMAIL  # noqa: E402

# Cron: minute hour dom month dow — dow 1–5 = Mon–Fri (0=Sun, 6=Sat)
# Every 30 min on wall clock in New York (EST/EDT via America/New_York)
SCHEDULE_NY = CronTriggerTimetable("*/30 * * * 1-5", timezone="America/New_York")

default_args = {
    "instruments": ["EUR_USD", "GBP_USD", "AUD_USD", "USD_CAD"],
    "retries": 1,
    "email": [NOTIFICATION_EMAIL],
    "email_on_failure": True,
    "email_on_retry": False,
}

dag = DAG(
    dag_id="trade_bot_m30",
    description="Trade bot for M30 granularity",
    default_args=default_args,
    schedule=SCHEDULE_NY,
    start_date=pendulum.datetime(2026, 12, 20),
    catchup=False,
    tags=["oanda", "fx", "trade", "m30"],
    max_active_runs=1,
)

start = EmptyOperator(task_id="start", dag=dag)
end = EmptyOperator(task_id="end", dag=dag)

for instrument in default_args["instruments"]:
    trading_task =  PythonOperator(
            task_id=f"trading_{instrument}",
            python_callable=trading_cycle,
            op_kwargs={
                "instrument": instrument,
                "granularity": "M30",
            },
            dag=dag,
        )

    start >> trading_task >> end