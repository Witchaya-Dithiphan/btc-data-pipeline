-- fact_candle: one row per candle (symbol, timeframe, open_time).
-- Joins to dim_date on date_key and to dim_hour on hour_key.
CREATE OR REPLACE VIEW mart.fact_candle AS
SELECT
    symbol,
    timeframe,
    open_time,
    DATE(open_time)                              AS date_key,
    EXTRACT(HOUR FROM open_time)                 AS hour_key,
    p.open, p.high, p.low, p.close,
    p.tick_volume, p.spread_usd,
    p.high - p.low                               AS candle_range,
    f.atr, f.ema200,
    -- 1 low, 2 medium, 3 high: equal thirds of all candles by ATR, NULL without ATR.
    -- Relative to the whole history, so a candle's level can change as data arrives and
    -- uses later candles: fine for analysis, not for a trading rule.
    IF(f.atr IS NULL, NULL,
       NTILE(3) OVER (PARTITION BY p.symbol, p.timeframe, f.atr IS NULL
                      ORDER BY f.atr)) AS volatility_level,
    -- the three conditions behind entry_signal: 1 up, -1 down, 0 none
    -- (volume_signal is only 1 or 0); NULL during warm-up
    s.breakout_signal, s.trend_signal, s.volume_signal,
    s.entry_signal
FROM staging.prices AS p
-- LEFT JOIN: the first candles have no signal yet (indicator warm-up).
LEFT JOIN staging.features AS f USING (symbol, timeframe, open_time)
LEFT JOIN staging.signals AS s USING (symbol, timeframe, open_time);
