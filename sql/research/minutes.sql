SELECT publication_id, venue, instrument_id, minute_bucket,
       "open", high, low, "close", trade_count, volume, notional, vwap
FROM minutes
WHERE venue = $venue AND instrument_id = $instrument
  AND minute_bucket >= $start_minute AND minute_bucket < $end_minute
ORDER BY minute_bucket
