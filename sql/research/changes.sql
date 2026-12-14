SELECT $before_id AS before_id, $after_id AS after_id, venue, instrument_id, minute_bucket,
       CASE WHEN a.publication_id IS NULL THEN 'added'
            WHEN b.publication_id IS NULL THEN 'removed' ELSE 'changed' END AS change_type,
       a.volume AS before_volume, b.volume AS after_volume,
       a.vwap AS before_vwap, b.vwap AS after_vwap
FROM previous_minutes a FULL OUTER JOIN minutes b USING (venue, instrument_id, minute_bucket)
WHERE (a.day_bucket, a."open", a.high, a.low, a."close", a.trade_count, a.volume, a.notional, a.vwap)
   IS DISTINCT FROM
      (b.day_bucket, b."open", b.high, b.low, b."close", b.trade_count, b.volume, b.notional, b.vwap)
ORDER BY venue, instrument_id, minute_bucket
