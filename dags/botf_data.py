"""Hourly data pipeline: MT5 bars -> raw_prices -> prices -> features -> signals.

Each task runs one pipeline module, the same command you can run by hand, so the
logic lives in pipeline/ and this file only sets the order and the schedule.
Needs pipeline/mt5_service.py running on the Windows host.
"""
from datetime import timedelta

import pendulum
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

with DAG(
    dag_id="btc_data_pipeline",
    # Minute 1 of every hour: the bar that just closed needs a moment to appear.
    schedule="1 * * * *",
    start_date=pendulum.datetime(2026, 12, 12, tz="UTC"),
    # extract only fetches the latest bars, so rerunning missed hours would not
    # recover anything. Fill gaps with `python -m pipeline.backfill`.
    catchup=False,
    max_active_runs=1,
    default_args={
        # extract fails on purpose when the newest bar is not there yet
        "retries": 4,
        "retry_delay": timedelta(seconds=30),
        # a hung request must not block the following hours
        "execution_timeout": timedelta(minutes=1),
    },
    description="Hourly BTCUSD bars: extract, clean, check quality, features, signals",
    tags=["btc", "etl"],
):
    extract = BashOperator(task_id="extract", bash_command="python -m pipeline.extract_mt5")
    clean = BashOperator(task_id="clean", bash_command="python -m pipeline.clean")
    # No retries: checking the same bad data again gives the same result.
    quality = BashOperator(task_id="quality", bash_command="python -m pipeline.quality", retries=0)
    features = BashOperator(task_id="features", bash_command="python -m pipeline.features")
    signals = BashOperator(task_id="signals", bash_command="python -m pipeline.signals")

    # A failed step stops everything after it.
    extract >> clean >> quality >> features >> signals
