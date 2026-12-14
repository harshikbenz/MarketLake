-- The caller pins one approved snapshot. A row requires both a closed day and available data.
SELECT publication_id AS source_publication, CAST($available AS BIGINT) AS available_at_ns,
       CAST($cutoff AS BIGINT) AS as_of_ns, 'unadjusted' AS adjustment, 'USD' AS currency,
       venue, instrument_id, day_bucket, "open", high, low, "close", volume, notional,
       trade_count, active_minutes, vwap
FROM daily
WHERE $available <= $cutoff AND (day_bucket + 1) * 86400000000000 <= $cutoff
ORDER BY venue, instrument_id, day_bucket
