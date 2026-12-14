-- fact_order: one row per order the executor sent.
-- How well it was sent, not whether it made money. date_key and hour_key are when it was
-- sent. balance_at_send is left out on purpose.
CREATE OR REPLACE VIEW mart.fact_order AS
SELECT
  id                                  AS order_id,
  symbol, timeframe, open_time,
  DATE(sent_at)                       AS date_key,
  EXTRACT(HOUR FROM sent_at)          AS hour_key,
  side, lot, status,
  req_price, fill_price,
  -- positive = a worse price than asked, for both sides
  IF(side = 'buy', fill_price - req_price, req_price - fill_price)   AS slippage_usd,
  latency_sec,
  -- open_time is when the candle opened; H1 candles close one hour later
  TIMESTAMP_DIFF(sent_at,
                 TIMESTAMP_ADD(open_time, INTERVAL 1 HOUR),
                 SECOND)              AS delay_after_close_sec
FROM staging.orders;
