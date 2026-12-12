-- Deals: what the broker says actually happened, copied from MT5 history.
-- One trade usually has two rows, the entry ('in') and the exit ('out'),
-- which share the same position_id.
CREATE TABLE deals (
    -- The broker's own deal number. It is unique, so syncing the same history
    -- twice cannot create duplicates.
    ticket BIGINT PRIMARY KEY,

    position_id BIGINT NOT NULL,     -- links the entry deal to the exit deal

    -- Links the entry deal to orders.mt5_order. Not UNIQUE (one order can be
    -- filled in parts) and not a foreign key (when SL or TP closes a trade the
    -- broker creates that order, so it is never in our orders table).
    mt5_order BIGINT NOT NULL,

    symbol TEXT NOT NULL,
    magic BIGINT NOT NULL,           -- identifies the program that traded
    time TIMESTAMPTZ NOT NULL,
    type TEXT NOT NULL,              -- 'buy' or 'sell'
    entry TEXT NOT NULL,             -- 'in' or 'out'
    reason TEXT NOT NULL,            -- what triggered it, e.g. 'sl', 'tp'
    price NUMERIC(10,2) NOT NULL,
    volume NUMERIC(10,2) NOT NULL,   -- lots
    profit NUMERIC(10,2) NOT NULL,   -- negative for a loss, 0 on entry
    commission NUMERIC(10,2) NOT NULL,
    swap NUMERIC(10,2) NOT NULL,     -- overnight holding fee
    comment TEXT
);
