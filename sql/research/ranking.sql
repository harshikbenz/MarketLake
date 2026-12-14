SELECT publication_id, venue, day_bucket, instrument_id, notional AS dollar_volume,
       DENSE_RANK() OVER (PARTITION BY venue, day_bucket ORDER BY notional DESC) AS volume_rank
FROM daily
WHERE venue = $venue AND day_bucket = $day
ORDER BY volume_rank, instrument_id
