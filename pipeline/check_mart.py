"""Check that the BigQuery mart still matches staging.

Run from the project root:  python -m pipeline.check_mart
Every number must be 0. Otherwise the script exits with an error, which turns the
Airflow task red. A missing view (the sandbox deletes it after 60 days) fails too.
"""
from dotenv import load_dotenv
from google.cloud import bigquery

# Each column counts one kind of problem.
CHECKS = """
SELECT
  -- rows gained or lost between staging and the fact view
  (SELECT COUNT(*) FROM mart.fact_candle)
    - (SELECT COUNT(*) FROM staging.prices) AS row_difference,

  -- broken grain: more than one row for the same candle
  (SELECT COUNT(*) - COUNT(DISTINCT CONCAT(symbol, timeframe, CAST(open_time AS STRING)))
     FROM mart.fact_candle) AS duplicate_rows,

  -- fact rows with no partner in a dimension
  (SELECT COUNT(*)
     FROM mart.fact_candle AS f
     LEFT JOIN mart.dim_date AS d USING (date_key)
    WHERE d.date_key IS NULL) AS missing_dates,

  (SELECT COUNT(*)
     FROM mart.fact_candle AS f
     LEFT JOIN mart.dim_hour AS h USING (hour_key)
    WHERE h.hour_key IS NULL) AS missing_hours,

  -- every signal in staging has exactly one outcome row
  (SELECT COUNT(*) FROM mart.fact_signal_outcome)
    - (SELECT COUNT(*) FROM staging.signals WHERE entry_signal != 0) AS outcome_row_difference,

  (SELECT COUNT(*) - COUNT(DISTINCT CONCAT(symbol, timeframe, CAST(open_time AS STRING)))
     FROM mart.fact_signal_outcome) AS outcome_duplicate_rows,

  -- the quality fact keeps every check; its days can lack candles, so dim_date
  -- (built from prices) is checked for them too
  (SELECT COUNT(*) FROM mart.fact_quality_check)
    - (SELECT COUNT(*) FROM staging.quality_checks) AS quality_row_difference,

  (SELECT COUNT(*) - COUNT(DISTINCT quality_check_id)
     FROM mart.fact_quality_check) AS quality_duplicate_rows,

  (SELECT COUNT(*)
     FROM mart.fact_quality_check AS q
     LEFT JOIN mart.dim_date AS d USING (date_key)
    WHERE d.date_key IS NULL) AS quality_missing_dates,

  -- open trades are not in fact_trade, so only its grain is checked
  (SELECT COUNT(*) FROM mart.fact_order)
    - (SELECT COUNT(*) FROM staging.orders) AS order_row_difference,

  (SELECT COUNT(*) - COUNT(DISTINCT order_id)
     FROM mart.fact_order) AS order_duplicate_rows,

  (SELECT COUNT(*) - COUNT(DISTINCT order_id)
     FROM mart.fact_trade) AS trade_duplicate_rows,

  -- the signal rows compared against the baseline are the ones in the outcome fact
  (SELECT COUNT(*) FROM mart.signal_vs_baseline WHERE sample = 'signal' AND horizon_h = 1)
    - (SELECT COUNT(*) FROM mart.fact_signal_outcome WHERE move_1h IS NOT NULL)
    AS signal_sample_difference
"""


def failed_checks(row):
    """Return the names of the checks that found a problem."""
    return [name for name, value in row.items() if value != 0]


if __name__ == "__main__":
    load_dotenv()  # sets GOOGLE_APPLICATION_CREDENTIALS before the client is created
    client = bigquery.Client()

    # The query returns exactly one row.
    row = dict(next(iter(client.query(CHECKS).result())))
    print(row)

    failed = failed_checks(row)
    if failed:
        raise SystemExit(f"mart check failed: {failed}")
