-- fact_signal_outcome: one row per buy or sell signal (symbol, timeframe, open_time).
-- move_*: price change in USD that many hours after the signal candle closed, in the
-- direction of the signal (positive = price went the signalled way). NULL until that
-- much time has passed. Not profit: no spread, stop-loss or take-profit.
CREATE OR REPLACE VIEW mart.fact_signal_outcome AS
WITH candles AS (
  -- LEAD counts rows (1 row = 1 hour while no candle is missing), so it runs
  -- over every candle, before the filter below.
  SELECT
    symbol, timeframe, open_time, date_key, hour_key, entry_signal, close,
    LEAD(close, 1) OVER w AS close_1h,
    LEAD(close, 4) OVER w AS close_4h,
    LEAD(close, 24) OVER w AS close_24h
  FROM mart.fact_candle
  WINDOW w AS (PARTITION BY symbol, timeframe ORDER BY open_time)
)
SELECT
  symbol, timeframe, open_time, date_key, hour_key,
  entry_signal AS direction,
  close AS signal_close,
  (close_1h  - close) * entry_signal AS move_1h,
  (close_4h  - close) * entry_signal  AS move_4h,
  (close_24h - close) * entry_signal  AS move_24h
FROM candles
WHERE entry_signal != 0;
