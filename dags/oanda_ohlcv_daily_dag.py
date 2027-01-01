"""
Daily OANDA OHLCV ingest (Tue–Sat 00:00 UTC).

After ``trade_bot_m30`` ``end`` succeeds for the same logical run (Tue–Sat 00:00 UTC,
aligned with ``0 0 * * 2-6`` and trade_bot ``0,30 * * * 2-5`` / ``0 0 * * 6``).

Requires on Airflow workers:
  - Volume: WORKFLOW_DIR → /opt/airflow/workflow (see ~/airflow/docker-compose.yaml)
  - Package: oanda.lib.data (Pricing, OandaDatabase) via airflow_tasks.fetch_and_upsert_ohlcv
  - Secrets: workflow/oanda/.env or env vars OANDA_*, DATABASE_URL
"""

from __future__ import annotations

import os
import sys
from pathlib import Path

import pendulum
from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.standard.sensors.external_task import ExternalTaskSensor
from airflow.providers.smtp.operators.smtp import EmailOperator
from airflow.timetables.trigger import CronTriggerTimetable
from oanda.lib.Helper import NOTIFICATION_EMAIL

_WORKFLOW_ROOT = Path(os.environ.get("WORKFLOW_ROOT", "/opt/airflow/workflow"))
if _WORKFLOW_ROOT.is_dir() and str(_WORKFLOW_ROOT) not in sys.path:
    sys.path.insert(0, str(_WORKFLOW_ROOT))

from oanda.lib.airflow_tasks import fetch_and_upsert_ohlcv  # noqa: E402

# Cron: minute hour dom month dow — dow 2–6 = Tue–Sat (no Sun=0, Mon=1)
SCHEDULE_UTC = CronTriggerTimetable("0 0 * * 2-6", timezone="UTC")

default_args = {
    "instruments": ["EUR_USD", "GBP_USD", "USD_JPY", "USD_CHF", "USD_CAD", "AUD_USD", "SPX500_USD"],
    "granularities": ["M1", "M30"],
    "retries": 3,
    "email": [NOTIFICATION_EMAIL],
    "email_on_failure": True,
    "email_on_retry": False,
}

dag = DAG(
    dag_id="oanda_ohlcv_daily",
    description="Fetch OANDA OHLCV and upsert to Postgres (Tue–Sat midnight UTC)",
    default_args=default_args,
    schedule=SCHEDULE_UTC,
    start_date=pendulum.datetime(2015, 10, 1, tz="UTC"),
    catchup=True,
    tags=["oanda", "fx", "ohlcv"],
    max_active_runs=1,
    max_active_tasks=3,
)

# Default: same logical_date as this run (both fire 00:00 UTC Tue–Sat). If ingest ever pairs
# with the wrong trade_bot slot (e.g. Fri 23:30 vs Sat 00:00), add execution_date_fn using data_interval_end.
wait_trade_bot_m30_end = ExternalTaskSensor(
    task_id="wait_trade_bot_m30_end",
    external_dag_id="trade_bot_m30",
    external_task_id="end",
    mode="reschedule",
    poke_interval=60,
    timeout=6 * 3600,
    dag=dag,
)

end = EmailOperator(
    task_id="end",
    to=NOTIFICATION_EMAIL,
    subject="Airflow [success] {{ dag.dag_id }} — {{ run_id }}",
    html_content=(
        "<p>All OHLCV fetch tasks finished successfully.</p>"
        "<p><strong>DAG</strong> {{ dag.dag_id }}<br/>"
        "<strong>Run</strong> {{ run_id }}<br/>"
        "<strong>Interval end</strong> {{ data_interval_end }}</p>"
    ),
    conn_id="smtp_default",
    dag=dag,
)

for instrument in default_args["instruments"]:
    for granularity in default_args["granularities"]:
        fetch_ohlcv_task =  PythonOperator(
                task_id=f"fetch_ohlcv_{instrument}_{granularity}",
                python_callable=fetch_and_upsert_ohlcv,
                op_kwargs={
                    "INSTRUMENT": instrument,
                    "GRANULARITY": granularity,
                    # Fetch the last 30 hours of data, so there could be 6 hours overlap each day. This way to avoid missing data.
                    "FROM_TIME": "{{ (data_interval_start - macros.timedelta(hours=30)).in_timezone('UTC').strftime('%Y.%m.%d %H:%M:%S') }}",
                    "TO_TIME": "{{ data_interval_end.in_timezone('UTC').strftime('%Y.%m.%d %H:%M:%S') }}",
                },
                dag=dag,
            )

        wait_trade_bot_m30_end >> fetch_ohlcv_task >> end