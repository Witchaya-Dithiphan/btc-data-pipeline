-- Orders: what the executor asked the broker to do, at most one per signal.
-- The row is written before sending, so a crash still leaves a record.
CREATE TABLE orders (
    id SERIAL NOT NULL PRIMARY KEY,

    -- client_id is our own reference, sent to MT5 in the order comment so a
    -- resend can be detected: <symbol>-<timeframe>-<open_time as epoch seconds>.
    client_id TEXT NOT NULL UNIQUE,

    -- The signal this order came from.
    symbol TEXT NOT NULL,
    timeframe TEXT NOT NULL,
    open_time TIMESTAMPTZ NOT NULL,

    -- Values known before sending.
    side TEXT NOT NULL,
    lot NUMERIC(10,2) NOT NULL,
    balance_at_send NUMERIC(10,2) NOT NULL,
    req_price NUMERIC(10,2) NOT NULL,
    sl NUMERIC(10,2) NOT NULL,
    tp NUMERIC(10,2) NOT NULL,
    spread_at_send NUMERIC(10,2) NOT NULL,

    -- Copied from features, which can be recomputed later; the order keeps
    -- the values it was actually sized with.
    atr DOUBLE PRECISION NOT NULL,
    sl_distance DOUBLE PRECISION NOT NULL,

    -- Known only after the broker answers, so these can be empty.
    -- mt5_order stays NULL, not 0, when sending fails.
    fill_price NUMERIC(10,2),
    mt5_order BIGINT UNIQUE,
    retcode INTEGER,
    status TEXT NOT NULL,
    sent_at TIMESTAMPTZ,
    latency_sec NUMERIC(10,2),

    -- The signal must exist. No ON DELETE CASCADE: order history is kept.
    FOREIGN KEY (symbol, timeframe, open_time) REFERENCES signals,

    -- One order per signal, even if the code has a bug.
    UNIQUE (symbol, timeframe, open_time)
);
