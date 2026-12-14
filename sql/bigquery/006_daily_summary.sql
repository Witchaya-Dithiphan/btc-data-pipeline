-- daily_summary: one row per symbol, timeframe and UTC day.
-- candles below 24 means the day is not complete (the first day, or today): close and
-- change_pct are then the latest values, not the end of the day.
CREATE OR REPLACE VIEW mart.daily_summary AS
WITH days AS (
  -- open and close are picked by time, not by size
  SELECT
    symbol, timeframe, date_key,
    ARRAY_AGG(open ORDER BY open_time LIMIT 1)[OFFSET(0)] AS open,
    MAX(high) AS high,
    MIN(low) AS low,
    ARRAY_AGG(close ORDER BY open_time DESC LIMIT 1)[OFFSET(0)] AS close,
    COUNT(*) AS candles
  FROM mart.fact_candle
  GROUP BY symbol, timeframe, date_key
)
SELECT
  *,
  -- change from the previous day's close; NULL on the first day
  ROUND(100 * (close - LAG(close) OVER w) / LAG(close) OVER w, 2) AS change_pct
FROM days
WINDOW w AS (PARTITION BY symbol, timeframe ORDER BY date_key);
