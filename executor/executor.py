"""Turn pending signals into orders on an MT5 demo account.

Run from the project root:
    python -m executor.executor          dry run: print the orders, send nothing
    python -m executor.executor --send   send the orders to the demo account
Stop with Ctrl+C. Runs on Windows with the MT5 terminal open. Every 10 seconds it
expires signals that are too old to trade and handles each fresh one.
"""
import sys
import time

import pandas as pd
from sqlalchemy import text

import config
from pipeline.db import get_engine, load_to_db
from src.risk.position_sizer import calculate_position_size

READ_PENDING = """
    SELECT F.symbol, F.timeframe, F.open_time, entry_signal, sl_distance, atr
    FROM signals as S
    INNER JOIN features as F USING (symbol, timeframe, open_time)
    WHERE S.status = 'pending'
    ORDER BY S.open_time
"""

# The primary key picks the row. status = 'pending' stops this from overwriting a
# signal that is already being sent or has been sent.
EXPIRE_SIGNAL = """
    UPDATE signals
    SET status = 'expired', updated_at = now()
    WHERE symbol = :symbol
        AND timeframe = :timeframe
        AND open_time = :open_time
        AND status = 'pending'
"""

CLAIM_SIGNAL = """
    UPDATE signals
    SET status = 'sending', updated_at = now()
    WHERE symbol = :symbol
        AND timeframe = :timeframe
        AND open_time = :open_time
        AND status = 'pending'
"""

# The final state of a claimed signal: sent, skipped or failed.
FINISH_SIGNAL = """
    UPDATE signals
    SET status = :status, updated_at = now()
    WHERE symbol = :symbol
        AND timeframe = :timeframe
        AND open_time = :open_time
        AND status = 'sending'
"""

# The order as requested, saved before it is sent. The broker's answer (fill price,
# ticket, retcode) is not known yet, so those columns stay NULL.
INSERT_ORDER = """
    INSERT INTO orders (client_id, symbol, timeframe, open_time, side, lot, balance_at_send, req_price, sl, tp, spread_at_send, atr, sl_distance, status)
    VALUES (:client_id, :symbol, :timeframe, :open_time, :side, :lot, :balance_at_send, :req_price, :sl, :tp, :spread_at_send, :atr, :sl_distance, 'sending')
"""

# Fills in the broker's answer. status = 'sending' stops a result that is already
# recorded from being overwritten.
UPDATE_ORDER = """
    UPDATE orders
    SET retcode = :retcode, fill_price = :fill_price, mt5_order = :mt5_order, sent_at = :sent_at, latency_sec = :latency_sec, status = :status
    WHERE symbol = :symbol
        AND timeframe = :timeframe
        AND open_time = :open_time
        AND status = 'sending'
"""

# Every round reads the same history again, so deals already saved are skipped
# (ticket is the primary key).
INSERT_DEALS = """
    INSERT INTO deals (ticket, position_id, mt5_order, symbol, magic, time, type, entry, reason, price, volume, profit, commission, swap, comment)
    VALUES (:ticket, :position_id, :mt5_order, :symbol, :magic, :time, :type, :entry, :reason, :price, :volume, :profit, :commission, :swap, :comment)
    ON CONFLICT DO NOTHING
"""

# One row that is overwritten every round, to show the executor is still running.
BEAT = """
    INSERT INTO executor_heartbeat (id, beat_at)
    VALUES (1, now())
    ON CONFLICT (id) DO UPDATE SET beat_at = now()
"""

# Signals left in 'sending' by a crash. id is NULL when no order row was saved.
READ_SENDING = """
    SELECT S.symbol, S.timeframe, S.open_time, O.id
    FROM signals as S
    LEFT JOIN orders as O USING (symbol, timeframe, open_time)
    WHERE S.status = 'sending'
    ORDER BY S.open_time
"""


def is_expired(open_time, now):
    """True when the bar closed more than 15 minutes before `now`."""
    # open_time is when the hourly bar opened, so it closes one hour later.
    return now - (open_time + pd.Timedelta(hours=1)) > pd.Timedelta(minutes=15)


def require_demo(mt5):
    """Stop the program unless the logged-in account is a demo account.

    Takes the MetaTrader5 module as an argument so tests can pass a fake one.
    """
    if not mt5.initialize():
        raise SystemExit(f"MT5 not available: {mt5.last_error()}")
    info = mt5.account_info()
    # An account that cannot be read is treated the same as a real one.
    if info is None or info.trade_mode != mt5.ACCOUNT_TRADE_MODE_DEMO:
        raise SystemExit("not a demo account, stopping")
    return info


# Written on every order this bot sends, to tell its positions apart from trades
# opened by hand. Do not change it while a position is open.
MAGIC = 20261213


def has_open_position(mt5, symbol):
    """True when this bot already has a position open on `symbol`."""
    positions = mt5.positions_get(symbol=symbol)
    # None means the question failed, () means nothing is open. Trading without
    # knowing could open a second position, so stop.
    if positions is None:
        raise SystemExit(f"cannot read positions: {mt5.last_error()}")
    return any(p.magic == MAGIC for p in positions)


def build_order(signal, bid, ask, sl_distance, balance):
    """Return side, lot, price, sl and tp for a signal, or None if the lot is 0."""
    # Same sizing and SL/TP rules as the backtest, so the two can be compared.
    lot = calculate_position_size(
        account_balance=balance,
        risk_percent=config.RISK_PERCENT,
        sl_distance=sl_distance,
        contract_size=config.CONTRACT_SIZE,
    )
    # The stop is too wide to trade even the smallest lot within the risk limit.
    if lot <= 0:
        return None

    # A buy fills at the ask and a sell at the bid.
    if signal == 1:
        side = "buy"
        price = ask
        sl = price - sl_distance
        tp = price + sl_distance * config.TP_RATIO
    elif signal == -1:
        side = "sell"
        price = bid
        sl = price + sl_distance
        tp = price - sl_distance * config.TP_RATIO
    else:
        raise ValueError(f"signal must be 1 or -1, got {signal}")

    return {"side": side, "lot": lot, "price": price, "sl": sl, "tp": tp}

def dry_run(mt5, signals, balance):
    """Print the order each fresh signal would send. Sends nothing."""
    for signal in signals.itertuples():
        bar = f"{signal.symbol} {signal.open_time}"

        # One position at a time, as in the backtest.
        if has_open_position(mt5, signal.symbol):
            print(f"{bar}: skip, a position is already open")
            continue

        # The current price, read at the moment the order would be sent.
        tick = mt5.symbol_info_tick(signal.symbol)
        if tick is None:
            raise SystemExit(f"cannot read the price: {mt5.last_error()}")

        order = build_order(signal.entry_signal, tick.bid, tick.ask, signal.sl_distance, balance)
        if order is None:
            print(f"{bar}: skip, stop too wide for the risk limit")
        else:
            print(f"{bar}: would send {order}")


def claim(engine, signal):
    """Mark the signal as being sent. False if it was not pending any more."""
    # Done before sending, so the next round cannot pick the same signal up. If two
    # executors run at once, only one of them gets the row.
    with engine.begin() as conn:
        result = conn.execute(text(CLAIM_SIGNAL), signal._asdict())
    return result.rowcount == 1


def make_client_id(signal):
    """<symbol>-<timeframe>-<open_time as epoch seconds>"""
    # Built from the signal alone, so the same bar always gets the same id, even
    # after a restart. It goes into the order comment in MT5.
    return f"{signal.symbol}-{signal.timeframe}-{int(signal.open_time.timestamp())}"


def already_sent(mt5, client_id, now):
    """True when MT5 already has an order or position with this comment."""
    # A sent order can be in any of the three: still open, still waiting, or
    # finished (for example closed by SL or TP). The extra day ahead allows for
    # the broker's server clock not being UTC.
    found = [
        mt5.positions_get(),
        mt5.orders_get(),
        mt5.history_orders_get(now - pd.Timedelta(days=7), now + pd.Timedelta(days=1)),
    ]
    for group in found:
        # None means the question failed. Answering "not sent" without knowing
        # could send the order twice, so stop.
        if group is None:
            raise SystemExit(f"cannot read orders: {mt5.last_error()}")
        for item in group:
            if item.comment == client_id:
                return True
    return False


def save_order(signal, order, balance, spread):
    """Record the order in the database. Call this before sending it."""
    # If the program dies while sending, this row shows that the order may have
    # reached the broker. A second row for the same signal is rejected.
    row = {
        "client_id": make_client_id(signal),
        "symbol": signal.symbol,
        "timeframe": signal.timeframe,
        "open_time": signal.open_time,
        "side": order["side"],
        "lot": order["lot"],
        "balance_at_send": balance,
        "req_price": order["price"],
        "sl": order["sl"],
        "tp": order["tp"],
        "spread_at_send": spread,
        "atr": signal.atr,
        "sl_distance": signal.sl_distance,
    }
    load_to_db(pd.DataFrame([row]), INSERT_ORDER)


def build_request(mt5, symbol, order, client_id):
    """The order as the dict that MT5's order_check and order_send expect."""
    return {
        "action": mt5.TRADE_ACTION_DEAL,  # trade now, not a pending order
        "symbol": symbol,
        "volume": order["lot"],
        "type": mt5.ORDER_TYPE_BUY if order["side"] == "buy" else mt5.ORDER_TYPE_SELL,
        # shortcut: 2 decimals fits BTCUSD; read symbol_info().digits for another symbol.
        "price": round(order["price"], 2),
        "sl": round(order["sl"], 2),
        "tp": round(order["tp"], 2),
        # How far the price may move before the broker refuses, in points (0.01).
        "deviation": 1000,
        "magic": MAGIC,
        # already_sent looks for the order by this text.
        "comment": client_id,
        "type_time": mt5.ORDER_TIME_GTC,
        # The whole lot or nothing, so the filled size is always the recorded one.
        "type_filling": mt5.ORDER_FILLING_FOK,
    }


def check_order(mt5, request):
    """True when the broker would accept the request. Sends nothing."""
    result = mt5.order_check(request)
    if result is None:
        raise SystemExit(f"order_check failed: {mt5.last_error()}")
    # order_check reports success as 0 (order_send uses 10009 instead).
    if result.retcode != 0:
        print(f"order rejected: {result.retcode} {result.comment}")
        return False
    return True

def record_result(signal, result, sent_at, latency):
    """Save the broker's answer on the order row and return "sent" or "failed"."""
    # 10009 is MT5's "done" for order_send.
    ok = result.retcode == 10009
    status = "sent" if ok else "failed"
    row = {
        "symbol": signal.symbol,
        "timeframe": signal.timeframe,
        "open_time": signal.open_time,
        "retcode": result.retcode,
        # A failed send reports 0. Store NULL: mt5_order is UNIQUE, so a second 0
        # would be rejected.
        "fill_price": result.price if ok else None,
        "mt5_order": result.order if ok else None,
        "sent_at": sent_at,
        "latency_sec": latency,
        "status": status,
    }
    load_to_db(pd.DataFrame([row]), UPDATE_ORDER)
    return status


def set_status(signal, status):
    """Close a claimed signal. False if it was not in 'sending' any more."""
    row = {
        "symbol": signal.symbol,
        "timeframe": signal.timeframe,
        "open_time": signal.open_time,
        "status": status,
    }
    result = load_to_db(pd.DataFrame([row]), FINISH_SIGNAL)
    return result == 1


def send_signal(engine, mt5, signal, balance):
    """Send the order for one pending signal and record what happened."""
    # Claim first. Without the claim the signal is not ours, so leave it alone.
    # Every return after this point must close it with set_status.
    if not claim(engine, signal):
        return

    # Every outcome is printed, so the person watching can tell what happened.
    bar = f"{signal.symbol} {signal.open_time}"
    client_id = make_client_id(signal)
    now = pd.Timestamp.now(tz="UTC")
    if already_sent(mt5, client_id, now):
        set_status(signal, "sent")
        print(f"{bar}: already sent, not sending again")
        return

    # One position at a time, as in the backtest.
    if has_open_position(mt5, signal.symbol):
        set_status(signal, "skipped")
        print(f"{bar}: skip, a position is already open")
        return

    tick = mt5.symbol_info_tick(signal.symbol)
    if tick is None:
        raise SystemExit(f"cannot read the price: {mt5.last_error()}")

    order = build_order(signal.entry_signal, tick.bid, tick.ask, signal.sl_distance, balance)
    if order is None:
        set_status(signal, "skipped")
        print(f"{bar}: skip, stop too wide for the risk limit")
        return

    request = build_request(mt5, signal.symbol, order, client_id)
    if not check_order(mt5, request):
        set_status(signal, "failed")
        print(f"{bar}: failed, the order did not pass the check")
        return

    # Saved before sending, so a crash still leaves a record.
    save_order(signal, order, balance, tick.ask - tick.bid)

    sent_at = pd.Timestamp.now(tz="UTC")
    start = time.monotonic()  # not affected if the PC clock is adjusted
    result = mt5.order_send(request)
    latency = time.monotonic() - start
    # No answer: the order may or may not have gone out. The signal stays
    # 'sending' so that it is not sent a second time.
    if result is None:
        raise SystemExit(f"order_send failed: {mt5.last_error()}")

    status = record_result(signal, result, sent_at, latency)
    set_status(signal, status)
    print(f"{bar}: {status} (retcode {result.retcode}) {order}")


def get_bot_deals(mt5, now):
    """The last 30 days of deals that belong to the bot's positions."""
    deals = mt5.history_deals_get(now - pd.Timedelta(days=30), now + pd.Timedelta(days=1))
    if deals is None:
        raise SystemExit(f"cannot read deals: {mt5.last_error()}")
    # Only the entry carries the bot's MAGIC: closing by hand gives 0. So find the
    # bot's positions first, then take every deal of those positions.
    position_ids = {deal.position_id for deal in deals if deal.magic == MAGIC}
    return [deal for deal in deals if deal.position_id in position_ids]


def deals_to_df(deals):
    """MT5 deals as a table with the column names and types of `deals`."""
    # With no rows there are no columns either, so the steps below would fail.
    if not deals:
        return pd.DataFrame()
    df = pd.DataFrame([deal._asdict() for deal in deals])
    df = df.rename(columns={"order": "mt5_order"})
    df["time"] = pd.to_datetime(df["time"], unit="s", utc=True)
    # MT5 gives numbers for these (DEAL_TYPE_*, DEAL_ENTRY_*, DEAL_REASON_*).
    df["type"] = df["type"].map({0: "buy", 1: "sell"})
    df["entry"] = df["entry"].map({0: "in", 1: "out"})
    df["reason"] = df["reason"].map(
        {0: "client", 1: "mobile", 2: "web", 3: "expert", 4: "sl", 5: "tp", 6: "stop out"}
    )
    return df


def sync_deals(mt5, now):
    """Copy the bot's new deals into the database. Returns how many were added."""
    deals = deals_to_df(get_bot_deals(mt5, now))
    return load_to_db(deals, INSERT_DEALS)


def beat(engine):
    """Record that the executor is alive."""
    with engine.begin() as conn:
        conn.execute(text(BEAT))


def find_deal(mt5, client_id, now):
    """The deal whose comment is `client_id`, or None if MT5 has none."""
    # The extra day ahead allows for the broker's server clock not being UTC.
    # shortcut: looks back 7 days, widen it if a signal can stay stuck longer.
    deals = mt5.history_deals_get(now - pd.Timedelta(days=7), now + pd.Timedelta(days=1))
    # None means the question failed, which is not the same as "not found".
    if deals is None:
        raise SystemExit(f"cannot read deals: {mt5.last_error()}")
    for deal in deals:
        if deal.comment == client_id:
            return deal
    return None


def recover(engine, mt5, signal, now):
    """Close a signal that was left in 'sending' by a crash.

    `signal` is a row of READ_SENDING. In MT5: sent. Not in MT5 but it has an
    orders row: failed, because it may have gone out. No orders row: it was never
    sent, so it goes back to pending.
    """
    deal = find_deal(mt5, make_client_id(signal), now)
    # id comes from `orders`, so it is empty (None or NaN) when there is no row.
    has_order = not pd.isna(signal.id)

    if deal is not None:
        status = "sent"
    elif has_order:
        status = "failed"
    else:
        status = "pending"

    # UPDATE_ORDER only changes a row that is still 'sending'. mt5_order has to be
    # filled, because v_trades joins the order to its deals with it.
    if has_order:
        row = {
            "symbol": signal.symbol,
            "timeframe": signal.timeframe,
            "open_time": signal.open_time,
            "status": status,
            "mt5_order": deal.order if deal is not None else None,
            "fill_price": deal.price if deal is not None else None,
            "sent_at": pd.to_datetime(deal.time, unit="s", utc=True) if deal is not None else None,
            # The broker's answer was lost with the crash.
            "retcode": None,
            "latency_sec": None,
        }
        load_to_db(pd.DataFrame([row]), UPDATE_ORDER)

    set_status(signal, status)
    print(f"{signal.symbol} {signal.open_time}: recovered as {status}")


if __name__ == "__main__":
    # Imported here because the library only exists on Windows.
    import MetaTrader5 as mt5

    # Sending has to be asked for, so a mistyped command stays a dry run.
    send = "--send" in sys.argv
    # One engine for the whole run, not a new one on every round.
    engine = get_engine()
    mode = "SENDING orders to demo" if send else "dry run"
    print(f"executor started ({mode})", flush=True)

    while True:
        # Checked every round: it gives a fresh balance, and stops if the
        # terminal has been switched to a non-demo account.
        account = require_demo(mt5)
        now = pd.Timestamp.now(tz="UTC")
        df = pd.read_sql(READ_PENDING, engine)
        mask = is_expired(df["open_time"], now)

        # Only speak when something happens, so real events are easy to find.
        count = load_to_db(df[mask], EXPIRE_SIGNAL)
        if count:
            print(f"marked {count} as expired")

        if send:
            # First, close whatever an earlier run left half done.
            for signal in pd.read_sql(READ_SENDING, engine).itertuples():
                recover(engine, mt5, signal, now)
            for signal in df[~mask].itertuples():
                send_signal(engine, mt5, signal, account.balance)
        else:
            dry_run(mt5, df[~mask], account.balance)

        # In both modes: it only reads MT5, and SL or TP can close a trade any time.
        new_deals = sync_deals(mt5, now)
        if new_deals:
            print(f"added {new_deals} deals to the database")

        # Last, so it only moves when the whole round finished.
        beat(engine)
        time.sleep(10)
