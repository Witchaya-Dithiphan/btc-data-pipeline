"""Extract hourly price bars from MetaTrader 5 and load them into raw_prices.

Run from the project root:  python -m pipeline.extract_mt5
Run this way it asks pipeline/mt5_service.py for the bars, so the service and the
MT5 terminal must be running. Safe to run again: bars already stored are skipped.
"""
import os

import pandas as pd
from dotenv import load_dotenv

from pipeline.db import load_to_db

load_dotenv()
SYMBOL = os.environ["MT5_SYMBOL"]

# ON CONFLICT DO NOTHING + the table's primary key make the load idempotent.
INSERT_RAW_PRICES = """
    INSERT INTO raw_prices (symbol, timeframe, time, open, high, low, close, tick_volume, spread, real_volume, fetched_at)
    VALUES (:symbol, :timeframe, :time, :open, :high, :low, :close, :tick_volume, :spread, :real_volume, :fetched_at)
    ON CONFLICT DO NOTHING
"""


def extract_from_mt5(count=5):
    """Return the last `count` closed H1 bars as a DataFrame shaped like raw_prices."""

    # Imported here because the library only exists on Windows: this module must
    # still import inside the Linux container, which uses extract_from_service().
    import MetaTrader5 as mt5

    if not mt5.initialize():
        raise SystemExit(f"MT5 not available: {mt5.last_error()}")

    mt5.symbol_select(SYMBOL, True)
    # Start at position 1: position 0 is the bar still forming, its prices can change.
    rates = mt5.copy_rates_from_pos(SYMBOL, mt5.TIMEFRAME_H1, 1, count)
    mt5.shutdown()

    # MT5 returns None instead of raising when the request fails.
    if rates is None:
        raise SystemExit("no data from MT5")

    df = pd.DataFrame(rates)
    # Columns MT5 does not send.
    df["symbol"] = SYMBOL
    df["timeframe"] = "H1"
    df["fetched_at"] = pd.Timestamp.now(tz="UTC")

    return df


def extract_from_service():
    """Return the same bars as extract_from_mt5(), fetched over HTTP from mt5_service."""
    address = os.environ["MT5_SERVICE_URL"] + "/rates"
    # An HTTP error (503 when MT5 is down) raises, so the run fails visibly.
    return pd.read_json(address)


def check_newest_bar(df, now):
    """Raise if the last bar that has closed by `now` is not in `df` yet."""
    # At 13:05 the 13:00 bar is still forming, so the 12:00 bar is the one expected.
    expected = now.floor("h") - pd.Timedelta(hours=1)
    newest = pd.to_datetime(df["time"].max(), unit="s", utc=True)
    if newest < expected:
        raise SystemExit(f"newest bar is {newest}, expected {expected}")


# Runs only when this file is executed, not when another module imports it.
if __name__ == "__main__":
    df = extract_from_service()
    inserted = load_to_db(df, INSERT_RAW_PRICES)
    print(f"fetched {len(df)}, inserted {inserted}")

    # MT5 can be a few minutes late with the new bar. Failing here (after saving
    # what did arrive) makes Airflow retry the task.
    check_newest_bar(df, pd.Timestamp.now(tz="UTC"))
