"""
M30 OANDA trade bot — one strategy cycle per instrument (Mon–Fri, UTC).

Schedule (UTC): every 30 minutes at :00 and :30 from **Monday 04:00** through
**Friday 23:30**, plus **Saturday 00:00** only (no Mon 00:00–03:30). DAG ``trade_bot_m30``
runs ``trading_cycle`` for each configured pair at granularity M30.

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
from airflow.timetables.trigger import MultipleCronTriggerTimetable

_WORKFLOW_ROOT = Path(os.environ.get("WORKFLOW_ROOT", "/opt/airflow/workflow"))
if _WORKFLOW_ROOT.is_dir() and str(_WORKFLOW_ROOT) not in sys.path:
    sys.path.insert(0, str(_WORKFLOW_ROOT))

from oanda.lib.airflow_tasks import trading_cycle  # noqa: E402
from oanda.lib.Helper import NOTIFICATION_EMAIL  # noqa: E402

# Cron: minute hour dom month dow (0=Sun … 6=Sat), timezone UTC.
# Mon: 04:00–23:30; Tue–Fri: 00:00–23:30; Sat: 00:00 only (extra run).
SCHEDULE_UTC = MultipleCronTriggerTimetable(
    "0,30 4-23 * * 1",
    "0,30 * * * 2-5",
    "0 0 * * 6",
    timezone="UTC",
)

default_args = {
    "instruments": ["EUR_USD", "GBP_USD", "AUD_USD", "USD_CAD", "USD_CHF", "USD_JPY","SPX500_USD"],
    "retries": 1,
    "email": [NOTIFICATION_EMAIL],
    "email_on_failure": True,
    "email_on_retry": False,
}

dag = DAG(
    dag_id="trade_bot_m30",
    description="Trade bot for M30 granularity",
    default_args=default_args,
    schedule=SCHEDULE_UTC,
    start_date=pendulum.datetime(2026, 12, 20, tz="UTC"),
    catchup=False,
    tags=["oanda", "fx", "trade", "m30"],
    max_active_runs=1,
    max_active_tasks=3,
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