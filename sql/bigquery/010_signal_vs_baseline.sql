-- signal_vs_baseline: does price go the signalled way more often after a signal than
-- after any candle? One row per candle, side, sample and horizon.
-- sample 'all candles' is the baseline: every candle counted once as a buy and once as
-- a sell. sample 'signal' keeps only the candles that signalled that side.
-- move: price change in USD after horizon_h hours, in the direction of side.
-- Not profit: no spread, stop-loss or take-profit. Rows exist only once the horizon
-- has passed.
CREATE OR REPLACE VIEW mart.signal_vs_baseline AS
WITH candles AS (
  -- LEAD runs over every candle, before any filter (1 row = 1 hour while no candle
  -- is missing)
  SELECT
    symbol, timeframe, open_time, hour_key, volatility_level, entry_signal,
    LEAD(close, 1)  OVER w - close AS change_1h,
    LEAD(close, 4)  OVER w - close AS change_4h,
    LEAD(close, 24) OVER w - close AS change_24h
  FROM mart.fact_candle
  WINDOW w AS (PARTITION BY symbol, timeframe ORDER BY open_time)
),
sides AS (
  SELECT 'buy' AS side, 1 AS direction
  UNION ALL
  SELECT 'sell', -1
),
samples AS (
  -- entry_signal is NULL while EMA200 cannot be computed yet: no signal was possible
  -- there, so those candles stay out of the baseline too
  SELECT c.*, s.side, s.direction, 'all candles' AS sample
  FROM candles AS c CROSS JOIN sides AS s
  WHERE c.entry_signal IS NOT NULL
  UNION ALL
  SELECT c.*, s.side, s.direction, 'signal' AS sample
  FROM candles AS c JOIN sides AS s ON c.entry_signal = s.direction
)
SELECT
  s.symbol, s.timeframe, s.open_time, h.session, s.volatility_level,
  s.side, s.sample, x.horizon_h,
  CONCAT(s.side, FORMAT(' %02dh', x.horizon_h)) AS label,  -- zero-padded so it sorts
  x.change * s.direction AS move,
  IF(x.change * s.direction > 0, 1, 0) AS win
FROM samples AS s
CROSS JOIN UNNEST([
  STRUCT(1 AS horizon_h, s.change_1h AS change),
  STRUCT(4 AS horizon_h, s.change_4h AS change),
  STRUCT(24 AS horizon_h, s.change_24h AS change)
]) AS x
JOIN mart.dim_hour AS h ON h.hour_key = s.hour_key
WHERE x.change IS NOT NULL;
