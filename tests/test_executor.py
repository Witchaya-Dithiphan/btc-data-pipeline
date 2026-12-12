from types import SimpleNamespace

import pandas as pd
import pytest

from executor.executor import MAGIC, has_open_position, is_expired, require_demo


def test_is_expired():
    # The 14:00 bar closes at 15:00, so it expires after 15:15.
    open_time = pd.Timestamp("2026-12-13 14:00", tz="UTC")

    assert not is_expired(open_time, pd.Timestamp("2026-12-13 15:01", tz="UTC"))
    assert not is_expired(open_time, pd.Timestamp("2026-12-13 15:15", tz="UTC"))
    assert is_expired(open_time, pd.Timestamp("2026-12-13 15:16", tz="UTC"))


def fake_mt5(info, connected=True):
    """Stand in for the MetaTrader5 module."""
    return SimpleNamespace(
        ACCOUNT_TRADE_MODE_DEMO=0,
        initialize=lambda: connected,
        last_error=lambda: "no terminal",
        account_info=lambda: info,
    )


def test_require_demo():
    demo = SimpleNamespace(trade_mode=0)
    assert require_demo(fake_mt5(demo)) is demo

    # contest (1), real (2), unreadable account, and no terminal must all stop.
    for mt5 in [
        fake_mt5(SimpleNamespace(trade_mode=1)),
        fake_mt5(SimpleNamespace(trade_mode=2)),
        fake_mt5(None),
        fake_mt5(demo, connected=False),
    ]:
        with pytest.raises(SystemExit):
            require_demo(mt5)


def fake_positions(result):
    return SimpleNamespace(positions_get=lambda symbol: result, last_error=lambda: "failed")


def test_has_open_position():
    mine = SimpleNamespace(magic=MAGIC)
    manual = SimpleNamespace(magic=0)

    assert not has_open_position(fake_positions(()), "BTCUSD")
    assert not has_open_position(fake_positions((manual,)), "BTCUSD")
    assert has_open_position(fake_positions((manual, mine)), "BTCUSD")

    with pytest.raises(SystemExit):
        has_open_position(fake_positions(None), "BTCUSD")
