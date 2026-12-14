-- fact_trade: one row per closed trade the executor sent (same matching as v_trades in
-- Postgres). Open trades and trades made by hand are left out. date_key and hour_key are
-- the exit. Assumes a position is closed by a single deal; check_mart tests that.
CREATE OR REPLACE VIEW mart.fact_trade AS
SELECT
  o.id                                                   AS order_id,
  o.symbol, o.timeframe,
  DATE(d_out.time)                                       AS date_key,
  EXTRACT(HOUR FROM d_out.time)                          AS hour_key,
  o.side,
  d_in.time                                              AS entry_time,
  d_in.price                                             AS entry_price,
  d_out.time                                             AS exit_time,
  d_out.price                                            AS exit_price,
  d_out.reason                                           AS exit_reason,
  TIMESTAMP_DIFF(d_out.time, d_in.time, MINUTE)                     AS holding_minutes,
  d_out.profit + d_out.swap + d_in.commission + d_out.commission AS pnl
FROM staging.orders AS o
JOIN staging.deals AS d_in
  ON o.mt5_order = d_in.mt5_order AND d_in.entry = 'in'
-- the exit deal is matched by position_id: a stop-loss creates its own order number
JOIN staging.deals AS d_out
  ON d_in.position_id = d_out.position_id AND d_out.entry = 'out';
