import pandas as pd
import pytest

from pipeline.extract_mt5 import check_newest_bar


def test_newest_bar():
    df = pd.DataFrame({"time": [pd.Timestamp("2026-12-12 12:00", tz="UTC").timestamp()]})

    check_newest_bar(df, pd.Timestamp("2026-12-12 13:05", tz="UTC"))
    with pytest.raises(SystemExit):
        check_newest_bar(df, pd.Timestamp("2026-12-12 14:05", tz="UTC"))
