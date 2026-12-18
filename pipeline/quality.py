"""Check the data in prices before anything else uses it.

Run from the project root:  python -m pipeline.quality
Every result is saved to quality_checks. Exits with an error if a "fail" check
finds a problem, so the following pipeline steps do not run.
"""
import pandas as pd
from pipeline.alert import send
from pipeline.db import get_engine, load_to_db

# fail = the data cannot be trusted, stop here. warn = record it and carry on.
SEVERITY = {
    "high_below_low": "fail",
    "price_not_positive": "fail",
    "missing_bars": "warn",
    "stale_data": "fail",
    "executor_stale": "warn",  # the data is fine even when nobody is trading
}

INSERT_CHECK = """
    INSERT INTO quality_checks (check_name, severity, n_rows)
    VALUES (:check_name, :severity, :n_rows)
"""


def read_prices():
    """Read all cleaned bars, oldest first."""
    return pd.read_sql("SELECT * FROM prices ORDER BY open_time", get_engine())


def run_checks(df):
    """Return how many problems each check found. 0 means passed."""
    results = {}

    # A bar's highest price can never be below its lowest price.
    results["high_below_low"] = (df["high"] < df["low"]).sum()

    # Rows where any price is zero or negative.
    prices = df[["open", "high", "low", "close"]]
    results["price_not_positive"] = (prices <= 0).any(axis=1).sum()

    # Count missing bars, not gaps: bars are hourly, so two bars 5 hours apart
    # have 4 missing between them.
    gap = df["open_time"].diff()
    hours = gap / pd.Timedelta(hours=1)
    results["missing_bars"] = int((hours - 1).clip(lower=0).sum())

    # Freshness: the newest bar should have opened within the last 2 hours.
    age = pd.Timestamp.now(tz="UTC") - df["open_time"].max()
    results["stale_data"] = int(age > pd.Timedelta(hours=2))

    return results


def check_heartbeat(beats):
    """1 if the executor has not reported in the last 5 minutes, else 0."""
    # An empty table means it has never run.
    if beats.empty:
        return 1
    age = pd.Timestamp.now(tz="UTC") - beats["beat_at"].iloc[0]
    return int(age > pd.Timedelta(minutes=5))


if __name__ == "__main__":
    results = run_checks(read_prices())
    beats = pd.read_sql("SELECT * FROM executor_heartbeat", get_engine())
    results['executor_stale'] = check_heartbeat(beats)

    rows = []
    failed = False
    for name, count in results.items():
        print(name, count)
        rows.append({"check_name": name, "severity": SEVERITY[name], "n_rows": int(count)})
        if SEVERITY[name] == "fail" and count > 0:
            failed = True
        # warn does not stop the run, but the chat channel should still hear about it.
        if SEVERITY[name] == "warn" and count > 0:
            send(f"WARN: {name} = {count}")

    # Save first, so a failing run still leaves a record of why.
    load_to_db(pd.DataFrame(rows), INSERT_CHECK)

    if failed:
        raise SystemExit("quality check failed")
