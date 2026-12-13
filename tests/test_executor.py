import re
from collections import namedtuple
from types import SimpleNamespace
from unittest.mock import MagicMock

import pandas as pd
import pytest

import config
import executor.executor as executor
from executor.executor import (
    MAGIC,
    already_sent,
    beat,
    build_order,
    build_request,
    check_order,
    claim,
    deals_to_df,
    dry_run,
    find_deal,
    get_bot_deals,
    has_open_position,
    is_expired,
    make_client_id,
    record_result,
    recover,
    require_demo,
    save_order,
    send_signal,
    set_status,
    sync_deals,
)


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


def test_build_order(monkeypatch):
    # Fixed settings, so changing config.py does not break this test.
    monkeypatch.setattr(config, "RISK_PERCENT", 0.03)
    monkeypatch.setattr(config, "CONTRACT_SIZE", 1.0)
    monkeypatch.setattr(config, "TP_RATIO", 2.2)
    prices = {"bid": 100000, "ask": 100010, "balance": 300}

    buy = build_order(1, sl_distance=500, **prices)
    assert buy == {"side": "buy", "lot": 0.01, "price": 100010, "sl": 99510, "tp": pytest.approx(101110)}

    sell = build_order(-1, sl_distance=500, **prices)
    assert sell == {"side": "sell", "lot": 0.01, "price": 100000, "sl": 100500, "tp": pytest.approx(98900)}

    # A stop this wide needs less than 0.01 lot.
    assert build_order(1, sl_distance=1000, **prices) is None

    with pytest.raises(ValueError):
        build_order(0, sl_distance=500, **prices)


def test_dry_run(monkeypatch, capsys):
    monkeypatch.setattr(config, "RISK_PERCENT", 0.03)
    monkeypatch.setattr(config, "CONTRACT_SIZE", 1.0)
    signals = pd.DataFrame(
        {"symbol": ["BTCUSD"], "open_time": ["14:00"], "entry_signal": [1], "sl_distance": [500.0]}
    )
    positions = ()
    mt5 = SimpleNamespace(
        positions_get=lambda symbol: positions,
        symbol_info_tick=lambda symbol: SimpleNamespace(bid=100000, ask=100010),
        last_error=lambda: "failed",
    )

    dry_run(mt5, signals, balance=300)
    assert "would send" in capsys.readouterr().out

    positions = (SimpleNamespace(magic=MAGIC),)
    dry_run(mt5, signals, balance=300)
    assert "already open" in capsys.readouterr().out


def fake_engine(rowcount):
    """An engine whose UPDATE reports `rowcount` changed rows."""
    conn = MagicMock()
    conn.execute.return_value.rowcount = rowcount
    engine = MagicMock()
    engine.begin.return_value.__enter__.return_value = conn
    return engine


def test_claim():
    signal = MagicMock()
    signal._asdict.return_value = {}

    assert claim(fake_engine(1), signal)
    assert not claim(fake_engine(0), signal)


def test_make_client_id():
    open_time = pd.Timestamp("2026-12-13 14:00", tz="UTC")
    signal = SimpleNamespace(symbol="BTCUSD", timeframe="H1", open_time=open_time)
    assert make_client_id(signal) == "BTCUSD-H1-1797170400"


def fake_history(positions=(), orders=(), history=()):
    return SimpleNamespace(
        positions_get=lambda: positions,
        orders_get=lambda: orders,
        history_orders_get=lambda start, end: history,
        last_error=lambda: "failed",
    )


def test_already_sent():
    now = pd.Timestamp("2026-12-13 15:00", tz="UTC")
    ours = SimpleNamespace(comment="botf-1")
    other = SimpleNamespace(comment="manual")

    assert not already_sent(fake_history(positions=(other,)), "botf-1", now)
    for place in ["positions", "orders", "history"]:
        assert already_sent(fake_history(**{place: (other, ours)}), "botf-1", now)
    for place in ["positions", "orders", "history"]:
        with pytest.raises(SystemExit):
            already_sent(fake_history(**{place: None}), "botf-1", now)


def test_save_order(monkeypatch):
    saved = []
    monkeypatch.setattr(executor, "load_to_db", lambda df, sql: saved.append((df, sql)))
    open_time = pd.Timestamp("2026-12-13 14:00", tz="UTC")
    signal = SimpleNamespace(
        symbol="BTCUSD", timeframe="H1", open_time=open_time, atr=300.0, sl_distance=500.0
    )
    order = {"side": "buy", "lot": 0.01, "price": 100010.0, "sl": 99510.0, "tp": 101110.0}

    save_order(signal, order, 1000.0, 10.0)

    df, sql = saved[0]
    # Every placeholder in the query must be filled, and nothing extra sent.
    assert set(df.columns) == set(re.findall(r":(\w+)", sql))
    assert df.loc[0, "client_id"] == "BTCUSD-H1-1797170400"
    assert df.loc[0, "req_price"] == 100010.0


def test_build_request():
    mt5 = MagicMock()
    order = {"side": "buy", "lot": 0.01, "price": 100010.004, "sl": 99510.456, "tp": 101110.0}

    request = build_request(mt5, "BTCUSD", order, "BTCUSD-H1-1")

    assert request["type"] == mt5.ORDER_TYPE_BUY
    assert (request["price"], request["sl"], request["tp"]) == (100010.0, 99510.46, 101110.0)
    assert (request["volume"], request["magic"], request["comment"]) == (0.01, MAGIC, "BTCUSD-H1-1")
    sell = build_request(mt5, "BTCUSD", {**order, "side": "sell"}, "x")
    assert sell["type"] == mt5.ORDER_TYPE_SELL


def test_check_order():
    mt5 = MagicMock()

    mt5.order_check.return_value = SimpleNamespace(retcode=0, comment="Done")
    assert check_order(mt5, {})
    mt5.order_check.return_value = SimpleNamespace(retcode=10019, comment="No money")
    assert not check_order(mt5, {})
    mt5.order_check.return_value = None
    with pytest.raises(SystemExit):
        check_order(mt5, {})


def test_record_result(monkeypatch):
    saved = []
    monkeypatch.setattr(executor, "load_to_db", lambda df, sql: saved.append((df, sql)))
    open_time = pd.Timestamp("2026-12-13 14:00", tz="UTC")
    signal = SimpleNamespace(symbol="BTCUSD", timeframe="H1", open_time=open_time)
    done = SimpleNamespace(retcode=10009, price=100010.5, order=123)
    no_money = SimpleNamespace(retcode=10019, price=0.0, order=0)

    assert record_result(signal, done, open_time, 0.25) == "sent"
    assert record_result(signal, no_money, open_time, 0.25) == "failed"

    (sent, sql), (failed, _) = saved
    assert set(re.findall(r":(\w+)", sql)) == set(sent.columns) == set(failed.columns)
    assert (sent.loc[0, "fill_price"], sent.loc[0, "mt5_order"]) == (100010.5, 123)
    assert failed.loc[0, "fill_price"] is None and failed.loc[0, "mt5_order"] is None


def test_set_status(monkeypatch):
    saved = []

    def fake_load(df, sql):
        saved.append((df, sql))
        return 1

    monkeypatch.setattr(executor, "load_to_db", fake_load)
    open_time = pd.Timestamp("2026-12-13 14:00", tz="UTC")
    signal = SimpleNamespace(symbol="BTCUSD", timeframe="H1", open_time=open_time)

    assert set_status(signal, "skipped")

    df, sql = saved[0]
    assert sql is executor.FINISH_SIGNAL
    assert set(re.findall(r":(\w+)", sql)) == set(df.columns)
    assert df.loc[0, "status"] == "skipped"


@pytest.mark.parametrize(
    "case, statuses, sends",
    [
        ({}, ["sent"], 1),
        ({"claimed": False}, [], 0),
        ({"already": True}, ["sent"], 0),
        ({"position": True}, ["skipped"], 0),
        ({"sl": 100000.0}, ["skipped"], 0),
        ({"check": 10019}, ["failed"], 0),
        ({"send": 10019}, ["failed"], 1),
    ],
)
def test_send_signal(monkeypatch, capsys, case, statuses, sends):
    monkeypatch.setattr(config, "RISK_PERCENT", 0.03)
    monkeypatch.setattr(config, "CONTRACT_SIZE", 1.0)
    closed = []
    monkeypatch.setattr(executor, "claim", lambda engine, s: case.get("claimed", True))
    monkeypatch.setattr(executor, "already_sent", lambda *a: case.get("already", False))
    monkeypatch.setattr(executor, "has_open_position", lambda *a: case.get("position", False))
    monkeypatch.setattr(executor, "set_status", lambda s, status: closed.append(status))
    monkeypatch.setattr(executor, "load_to_db", lambda df, sql: 1)
    mt5 = MagicMock()
    mt5.symbol_info_tick.return_value = SimpleNamespace(bid=100000.0, ask=100010.0)
    mt5.order_check.return_value = SimpleNamespace(retcode=case.get("check", 0), comment="")
    mt5.order_send.return_value = SimpleNamespace(
        retcode=case.get("send", 10009), price=100010.0, order=55
    )
    signal = SimpleNamespace(
        symbol="BTCUSD", timeframe="H1", open_time=pd.Timestamp("2026-12-13 14:00", tz="UTC"),
        entry_signal=1, sl_distance=case.get("sl", 500.0), atr=300.0,
    )

    send_signal(MagicMock(), mt5, signal, 1000.0)

    assert closed == statuses
    assert mt5.order_send.call_count == sends
    # Every signal that is closed says so on screen.
    assert ("BTCUSD" in capsys.readouterr().out) == bool(statuses)


Deal = namedtuple("Deal", "ticket order position_id magic time type entry reason")


def test_get_bot_deals():
    mine_in = Deal(1, 10, 10, MAGIC, 0, 0, 0, 3)
    mine_closed_by_hand = Deal(2, 11, 10, 0, 0, 1, 1, 0)
    someone_else = Deal(3, 12, 12, 0, 0, 0, 0, 0)
    mt5 = MagicMock()
    mt5.history_deals_get.return_value = (mine_in, mine_closed_by_hand, someone_else)
    now = pd.Timestamp("2026-12-14", tz="UTC")

    assert get_bot_deals(mt5, now) == [mine_in, mine_closed_by_hand]
    mt5.history_deals_get.return_value = None
    with pytest.raises(SystemExit):
        get_bot_deals(mt5, now)


def test_deals_to_df():
    df = deals_to_df([Deal(1, 10, 10, MAGIC, 1797181432, 1, 1, 4)])

    row = df.iloc[0]
    assert (row["mt5_order"], row["type"], row["entry"], row["reason"]) == (10, "sell", "out", "sl")
    assert row["time"] == pd.Timestamp("2026-12-13 17:03:52", tz="UTC")
    assert deals_to_df([]).empty


def test_sync_deals(monkeypatch):
    saved = []
    monkeypatch.setattr(executor, "load_to_db", lambda df, sql: saved.append((df, sql)) or len(df))
    mt5 = MagicMock()
    deal = MagicMock(magic=MAGIC, position_id=10)
    deal._asdict.return_value = dict(
        ticket=1, order=10, position_id=10, magic=MAGIC, time=0, type=0, entry=0, reason=3,
        symbol="BTCUSD", price=1.0, volume=0.01, profit=0.0, commission=0.0, swap=0.0, comment="",
    )
    mt5.history_deals_get.return_value = (deal,)

    assert sync_deals(mt5, pd.Timestamp("2026-12-14", tz="UTC")) == 1

    df, sql = saved[0]
    # Every placeholder in the query has a column to fill it.
    assert set(re.findall(r":(\w+)", sql)) <= set(df.columns)


def test_beat():
    engine = MagicMock()

    beat(engine)

    conn = engine.begin.return_value.__enter__.return_value
    assert str(conn.execute.call_args.args[0]) == executor.BEAT



def test_find_deal():
    mt5 = MagicMock()
    ours = SimpleNamespace(comment="botf-1")
    mt5.history_deals_get.return_value = (SimpleNamespace(comment="manual"), ours)
    now = pd.Timestamp("2026-12-14", tz="UTC")

    assert find_deal(mt5, "botf-1", now) is ours
    assert find_deal(mt5, "botf-2", now) is None
    # The window has to reach past `now`, for a broker clock ahead of UTC.
    assert mt5.history_deals_get.call_args.args[1] > now
    mt5.history_deals_get.return_value = None
    with pytest.raises(SystemExit):
        find_deal(mt5, "botf-1", now)


@pytest.mark.parametrize(
    "found, order_id, status",
    [
        (True, 12.0, "sent"),
        (False, 12.0, "failed"),
        (False, None, "pending"),
        (False, float("nan"), "pending"),
    ],
)
def test_recover(monkeypatch, found, order_id, status):
    closed, saved = [], []
    deal = SimpleNamespace(order=55, price=100010.0, time=1797181432) if found else None
    monkeypatch.setattr(executor, "find_deal", lambda *a: deal)
    monkeypatch.setattr(executor, "set_status", lambda s, new: closed.append(new))
    monkeypatch.setattr(executor, "load_to_db", lambda df, sql: saved.append((df, sql)))
    open_time = pd.Timestamp("2026-12-13 14:00", tz="UTC")
    signal = SimpleNamespace(symbol="BTCUSD", timeframe="H1", open_time=open_time, id=order_id)

    recover(None, None, signal, open_time)

    assert closed == [status]
    # The orders table is only touched when there is a row to close.
    assert len(saved) == (0 if pd.isna(order_id) else 1)
    for df, sql in saved:
        assert set(re.findall(r":(\w+)", sql)) == set(df.columns)
        assert df.loc[0, "status"] == status
        assert (df.loc[0, "mt5_order"] == 55) == found
