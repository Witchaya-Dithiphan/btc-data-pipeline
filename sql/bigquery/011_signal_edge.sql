-- signal_edge: the 24-hour result of signals next to the baseline, one row per side
-- and segment (everything, each session, each volatility level).
-- diff_pp = signal win rate minus baseline win rate, in percentage points.
-- Signals often come in clusters and 24-hour windows overlap, so the signals are not
-- independent: a small difference, or a segment with few signals, can be chance.
CREATE OR REPLACE VIEW mart.signal_edge AS
WITH segmented AS (
  SELECT v.symbol, v.timeframe, v.side, v.sample, v.move, v.win, g.segment_order, g.segment
  FROM mart.signal_vs_baseline AS v
  CROSS JOIN UNNEST([
    STRUCT(1 AS segment_order, 'All' AS segment),
    STRUCT(CASE v.session WHEN 'Asia' THEN 2 WHEN 'London' THEN 3
                          WHEN 'New York' THEN 4 ELSE 5 END AS segment_order,
           CONCAT('Session: ', v.session) AS segment),
    STRUCT(5 + v.volatility_level AS segment_order,
           CONCAT('Volatility: ', CASE v.volatility_level
             WHEN 1 THEN 'low' WHEN 2 THEN 'medium' WHEN 3 THEN 'high' END) AS segment)
  ]) AS g
  WHERE v.horizon_h = 24 AND g.segment IS NOT NULL
)
SELECT
  symbol, timeframe, side, segment_order, segment,
  COUNTIF(sample = 'signal') AS signals,
  ROUND(100 * AVG(IF(sample = 'signal', win, NULL)), 1) AS signal_win_pct,
  ROUND(100 * AVG(IF(sample = 'all candles', win, NULL)), 1) AS baseline_win_pct,
  ROUND(100 * (AVG(IF(sample = 'signal', win, NULL))
             - AVG(IF(sample = 'all candles', win, NULL))), 1) AS diff_pp,
  -- median, not mean: a few large moves pull the mean away from the typical signal
  ROUND(APPROX_QUANTILES(IF(sample = 'signal', move, NULL), 2)[SAFE_OFFSET(1)], 0)
    AS signal_median_move
FROM segmented
GROUP BY symbol, timeframe, side, segment_order, segment;
