CREATE TABLE IF NOT EXISTS ticks (
    source   text        NOT NULL,
    ticker   text        NOT NULL,
    price    numeric     NOT NULL,
    volume   numeric     NOT NULL,
    ts       timestamptz NOT NULL
);

CREATE INDEX IF NOT EXISTS ix_ticks_ticker_ts ON ticks (ticker, ts);
