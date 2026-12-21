CREATE SCHEMA IF NOT EXISTS marketlake_spot;

CREATE TABLE IF NOT EXISTS marketlake_spot.partitions (
    symbol text NOT NULL,
    day date NOT NULL,
    publication text NOT NULL,
    bars_sha256 text NOT NULL,
    trades bigint NOT NULL CHECK (trades > 0),
    active_minutes integer NOT NULL CHECK (active_minutes BETWEEN 1 AND 1440),
    PRIMARY KEY (symbol, day),
    UNIQUE (symbol, day, publication)
);

CREATE TABLE IF NOT EXISTS marketlake_spot.minutes (
    symbol text NOT NULL,
    day date NOT NULL,
    minute_bucket bigint NOT NULL CHECK (minute_bucket / 1440 = day - DATE '1970-01-01'),
    open numeric(18,8) NOT NULL,
    high numeric(18,8) NOT NULL,
    low numeric(18,8) NOT NULL,
    close numeric(18,8) NOT NULL,
    volume numeric(28,8) NOT NULL CHECK (volume > 0),
    notional numeric(38,16) NOT NULL CHECK (notional > 0),
    trade_count bigint NOT NULL CHECK (trade_count > 0),
    vwap numeric(18,8) NOT NULL,
    publication text NOT NULL,
    PRIMARY KEY (symbol, minute_bucket),
    FOREIGN KEY (symbol, day, publication)
        REFERENCES marketlake_spot.partitions (symbol, day, publication),
    CHECK (low > 0 AND low <= least(open, close, vwap) AND high >= greatest(open, close, vwap))
);

CREATE OR REPLACE VIEW marketlake_spot.daily AS
WITH days AS (
    SELECT symbol, day, count(*) AS active_minutes, sum(trade_count) AS trades,
           (array_agg(open ORDER BY minute_bucket))[1] AS open,
           max(high) AS high, min(low) AS low,
           (array_agg(close ORDER BY minute_bucket DESC))[1] AS close,
           sum(volume) AS volume, sum(notional) AS notional,
           sum(notional) / sum(volume) AS vwap
    FROM marketlake_spot.minutes
    GROUP BY symbol, day
)
SELECT *, CASE WHEN day = lag(day) OVER w + 1
               THEN close / lag(close) OVER w - 1 END AS daily_return
FROM days WINDOW w AS (PARTITION BY symbol ORDER BY day);
