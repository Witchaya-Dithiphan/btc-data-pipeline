-- data_health: one row that says whether the data can be trusted right now.
-- hours_old: age of the newest candle, computed when the view is queried.
-- missing_candles: gaps between existing candles only. A pipeline that stopped shows
-- up in hours_old, not here.
CREATE OR REPLACE VIEW mart.data_health AS
WITH gaps AS (
  -- hours between a candle and the one before it; 1 means nothing is missing
  SELECT
    open_time,
    TIMESTAMP_DIFF(open_time,
                   LAG(open_time) OVER (PARTITION BY symbol, timeframe ORDER BY open_time),
                   HOUR) AS hours_since_previous
  FROM staging.prices
)
SELECT
  MAX(open_time) AS latest_candle,
  TIMESTAMP_DIFF(CURRENT_TIMESTAMP(), MAX(open_time), HOUR) AS hours_old,
  SUM(hours_since_previous - 1) AS missing_candles,
  (SELECT COUNT(*) FROM staging.raw_prices) AS raw_rows,
  COUNT(*) AS price_rows,
  (SELECT COUNT(*) FROM staging.features) AS feature_rows,
  (SELECT COUNT(*) FROM staging.signals) AS signal_rows
FROM gaps;
