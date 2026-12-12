-- Heartbeat: the executor overwrites beat_at to show it is still running.
-- An old value means it has stopped.
CREATE TABLE executor_heartbeat (
    id INTEGER PRIMARY KEY DEFAULT 1,
    beat_at TIMESTAMPTZ NOT NULL DEFAULT now(),

    -- The table can only ever hold one row.
    CONSTRAINT chk_single_row CHECK (id=1)
);
