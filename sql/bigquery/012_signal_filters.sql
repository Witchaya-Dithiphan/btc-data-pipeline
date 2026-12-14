-- signal_filters: how often each entry condition is true on its own, and how often all
-- agree. One row per symbol, timeframe and condition. These are not funnel steps: each
-- condition is counted over the same candles.
CREATE OR REPLACE VIEW mart.signal_filters AS
SELECT
  symbol, timeframe, c.condition_order, c.condition_name,
  c.candles,
  ROUND(100 * c.candles / total, 1) AS pct
FROM (
  SELECT
    symbol, timeframe,
    COUNT(*) AS total,
    COUNTIF(trend_signal != 0) AS trend,
    COUNTIF(volume_signal = 1) AS volume,
    COUNTIF(breakout_signal != 0) AS breakout,
    COUNTIF(entry_signal != 0) AS entry
  FROM mart.fact_candle
  WHERE entry_signal IS NOT NULL
  GROUP BY symbol, timeframe
)
CROSS JOIN UNNEST([
  STRUCT(1 AS condition_order, 'Trend: price off EMA200' AS condition_name, trend AS candles),
  STRUCT(2, 'Volume above average', volume),
  STRUCT(3, 'Breakout of Bollinger Bands', breakout),
  STRUCT(4, 'Entry: all three agree', entry)
]) AS c;
