-- Installed in one new, dedicated schema. Bucket keys are UTC epoch units.
CREATE TABLE publications (
    publication_id text PRIMARY KEY CHECK (publication_id ~ '^[0-9a-f]{32}$'),
    parent_id text REFERENCES publications(publication_id),
    manifest_sha256 text NOT NULL CHECK (manifest_sha256 ~ '^[0-9a-f]{64}$'),
    available_at_ns bigint NOT NULL,
    loaded_at timestamptz NOT NULL DEFAULT clock_timestamp()
);

CREATE TABLE active (
    singleton boolean PRIMARY KEY CHECK (singleton),
    publication_id text REFERENCES publications(publication_id)
);
INSERT INTO active VALUES (true, NULL);

CREATE TABLE minutes (
    venue text NOT NULL, instrument_id text NOT NULL,
    day_bucket bigint NOT NULL, minute_bucket bigint NOT NULL,
    "open" numeric(18,8) NOT NULL, high numeric(18,8) NOT NULL,
    low numeric(18,8) NOT NULL, "close" numeric(18,8) NOT NULL,
    trade_count bigint NOT NULL CHECK (trade_count > 0),
    volume bigint NOT NULL CHECK (volume > 0),
    notional numeric(38,8) NOT NULL, vwap numeric(18,8) NOT NULL,
    publication_id text NOT NULL REFERENCES publications,
    PRIMARY KEY (publication_id, venue, instrument_id, minute_bucket),
    CHECK (day_bucket = minute_bucket / 1440),
    CHECK (low > 0 AND low <= least("open","close") AND greatest("open","close") <= high)
);

CREATE TABLE daily (
    venue text NOT NULL, instrument_id text NOT NULL, day_bucket bigint NOT NULL,
    "open" numeric(18,8) NOT NULL, high numeric(18,8) NOT NULL,
    low numeric(18,8) NOT NULL, "close" numeric(18,8) NOT NULL,
    trade_count bigint NOT NULL CHECK (trade_count > 0),
    volume bigint NOT NULL CHECK (volume > 0),
    notional numeric(38,8) NOT NULL,
    active_minutes bigint NOT NULL CHECK (active_minutes BETWEEN 1 AND 1440),
    vwap numeric(18,8) NOT NULL, publication_id text NOT NULL REFERENCES publications,
    PRIMARY KEY (publication_id, venue, instrument_id, day_bucket)
);

CREATE TABLE quotes (
    venue text NOT NULL, instrument_id text NOT NULL,
    day_bucket bigint NOT NULL, minute_bucket bigint NOT NULL,
    quote_count bigint NOT NULL CHECK (quote_count > 0),
    min_spread numeric(18,8) NOT NULL, max_spread numeric(18,8) NOT NULL,
    event_weighted_mean_spread numeric(18,8) NOT NULL,
    publication_id text NOT NULL REFERENCES publications,
    PRIMARY KEY (publication_id, venue, instrument_id, minute_bucket),
    CHECK (day_bucket = minute_bucket / 1440),
    CHECK (min_spread >= 0 AND event_weighted_mean_spread BETWEEN min_spread AND max_spread)
);

CREATE VIEW current_minutes AS SELECT m.* FROM minutes m JOIN active USING (publication_id);
CREATE VIEW current_daily AS SELECT d.* FROM daily d JOIN active USING (publication_id);
CREATE VIEW current_quotes AS SELECT q.* FROM quotes q JOIN active USING (publication_id);

-- Histories never share a window. Gaps break returns and the volatility window.
CREATE VIEW financial_features AS
WITH previous AS (
    SELECT m.*, lag(minute_bucket) OVER w AS prior_minute,
           lag("close") OVER w AS prior_close
    FROM minutes m
    WINDOW w AS (PARTITION BY publication_id, venue, instrument_id ORDER BY minute_bucket)
), changes AS (
    SELECT *, CASE WHEN prior_minute = minute_bucket - 1
                   THEN ("close" - prior_close) / prior_close END AS simple_return
    FROM previous
), rolling AS (
    SELECT *, CASE WHEN count(simple_return) OVER w = 5
                   THEN stddev_samp(simple_return) OVER w END AS volatility_5m
    FROM changes
    WINDOW w AS (PARTITION BY publication_id, venue, instrument_id
                 ORDER BY minute_bucket ROWS BETWEEN 4 PRECEDING AND CURRENT ROW)
)
SELECT publication_id, venue, instrument_id, minute_bucket,
       greatest(p.available_at_ns, (minute_bucket + 1) * 60000000000) AS known_at_ns,
       r."close", r.simple_return, r.volatility_5m, r.notional,
       q.event_weighted_mean_spread AS mean_spread
FROM rolling r JOIN publications p USING (publication_id)
LEFT JOIN quotes q USING (publication_id, venue, instrument_id, minute_bucket);
