-- One row per closed trade the bot sent: the order joined to its entry and exit
-- deals. Column names follow results/backtest_trades.csv so the two can be
-- compared. Trades that are still open, and deals with no order row (for example
-- trades made by hand), are left out.
-- pnl counts swap and the commission of both deals. balance is the account
-- balance when the order was sent, plus this trade's pnl.
-- Assumes a contract size of 1 (BTCUSD) and a position closed by a single deal.
CREATE VIEW v_trades AS
SELECT d_in.time AS entry_time,
       d_in.price AS entry_price,
       UPPER(o.side)  AS type,
       d_in.volume AS lot_size,
       o.sl AS sl_price,
       o.tp AS tp_price,
       o.sl_distance, o.atr,
       o.spread_at_send AS spread,
       d_out.time AS exit_time,
       d_out.price AS exit_price,
       UPPER(d_out.reason) AS result,
       d_out.profit + d_out.swap + d_in.commission + d_out.commission AS pnl,
       (d_out.profit + d_out.swap + d_in.commission + d_out.commission)
           / (o.sl_distance * d_in.volume) AS r_multiple,
       o.balance_at_send + (d_out.profit + d_out.swap + d_in.commission + d_out.commission) AS balance
FROM orders o
JOIN deals d_in ON o.mt5_order = d_in.mt5_order AND d_in.entry = 'in'
JOIN deals d_out ON d_in.position_id = d_out.position_id AND d_out.entry = 'out';
