"""Hourly data pipeline: MT5 bars -> raw_prices -> prices -> features -> signals -> BigQuery -> mart check.

Each task runs one pipeline module, the same command you can run by hand, so the
logic lives in pipeline/ and this file only sets the order and the schedule.
Needs pipeline/mt5_service.py running on the Windows host.
"""
from datetime import timedelta

import pendulum
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

from pipeline.alert import notify_failure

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
        # called after the last retry has failed
        "on_failure_callback": notify_failure,
    },
    description="Hourly BTCUSD bars: extract, clean, check quality, features, signals, load to BigQuery, check the mart",
    tags=["btc", "etl"],
):
    extract = BashOperator(task_id="extract", bash_command="python -m pipeline.extract_mt5")
    clean = BashOperator(task_id="clean", bash_command="python -m pipeline.clean")
    # No retries: checking the same bad data again gives the same result.
    quality = BashOperator(task_id="quality", bash_command="python -m pipeline.quality", retries=0)
    features = BashOperator(task_id="features", bash_command="python -m pipeline.features")
    signals = BashOperator(task_id="signals", bash_command="python -m pipeline.signals")

    # After signals on purpose: if BigQuery is down, signals are still produced, and the
    # next run reloads every table.
    load_to_bigquery = BashOperator(task_id="load_to_bigquery", bash_command="python -m pipeline.load_to_bigquery")

    # Runs after the load, so it only raises the alarm: bad rows are already in BigQuery.
    # No retries, for the same reason as quality; the next hour checks again.
    check_mart = BashOperator(task_id="check_mart", bash_command="python -m pipeline.check_mart", retries=0)

    # A failed step stops everything after it.
    extract >> clean >> quality >> features >> signals >> load_to_bigquery >> check_mart
