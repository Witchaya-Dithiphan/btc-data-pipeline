"""Turn pending signals into orders on an MT5 demo account.

Run from the project root:  python -m executor.executor
Runs on Windows with the MT5 terminal open. For now it only expires signals that
are too old to trade; it does not send orders yet.
"""
import pandas as pd

from pipeline.db import get_engine, load_to_db

READ_PENDING = """
    SELECT symbol, timeframe, open_time
    FROM signals
    WHERE status = 'pending'
    ORDER BY open_time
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


if __name__ == "__main__":
    # Imported here because the library only exists on Windows.
    import MetaTrader5 as mt5

    # Check the account before touching anything else.
    require_demo(mt5)

    df = pd.read_sql(READ_PENDING, get_engine())
    expired = df[is_expired(df["open_time"], pd.Timestamp.now(tz="UTC"))]
    print(f"pending {len(df)}, expired {len(expired)}")

    count = load_to_db(expired, EXPIRE_SIGNAL)
    print(f"marked {count} as expired")
