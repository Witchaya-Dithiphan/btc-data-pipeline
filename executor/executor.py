"""Turn pending signals into orders on an MT5 demo account.

Run from the project root:  python -m executor.executor   (stop with Ctrl+C)
Runs on Windows with the MT5 terminal open. Every 10 seconds it expires signals
that are too old to trade and prints the order each fresh one would send.
Dry run: it does not send orders yet.
"""
import pandas as pd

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


if __name__ == "__main__":
    import time

    # Imported here because the library only exists on Windows.
    import MetaTrader5 as mt5

    # One engine for the whole run, not a new one on every round.
    engine = get_engine()
    print("executor started (dry run)", flush=True)

    while True:
        # Checked every round: it gives a fresh balance, and stops if the
        # terminal has been switched to a non-demo account.
        account = require_demo(mt5)

        df = pd.read_sql(READ_PENDING, engine)
        mask = is_expired(df["open_time"], pd.Timestamp.now(tz="UTC"))

        # Only speak when something happens, so real events are easy to find.
        count = load_to_db(df[mask], EXPIRE_SIGNAL)
        if count:
            print(f"marked {count} as expired")

        dry_run(mt5, df[~mask], account.balance)

        time.sleep(10)
