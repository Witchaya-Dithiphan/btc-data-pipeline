import pandas as pd

from pipeline.quality import SEVERITY, check_heartbeat


def test_check_heartbeat():
    now = pd.Timestamp.now(tz="UTC")

    assert check_heartbeat(pd.DataFrame(columns=["beat_at"])) == 1
    assert check_heartbeat(pd.DataFrame({"beat_at": [now - pd.Timedelta(minutes=1)]})) == 0
    assert check_heartbeat(pd.DataFrame({"beat_at": [now - pd.Timedelta(minutes=10)]})) == 1
    # A stopped executor must never stop the data pipeline.
    assert SEVERITY["executor_stale"] == "warn"
