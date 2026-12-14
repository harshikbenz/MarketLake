-- Keep quote-only minutes. A missing quote cannot be treated as a locked spread.
SELECT publication_id, venue, instrument_id, day_bucket,
       COUNT(m.trade_count) AS traded_minutes, COUNT(q.quote_count) AS quoted_minutes,
       COUNT(*) FILTER (WHERE m.trade_count IS NOT NULL AND q.quote_count IS NOT NULL) AS both_minutes,
       COUNT(*) FILTER (WHERE q.quote_count IS NULL) AS unquoted_trade_minutes,
       1440 - COUNT(*) AS silent_minutes,
       MIN(q.min_spread) AS tightest_spread, MAX(q.max_spread) AS widest_spread
FROM minutes m FULL OUTER JOIN quotes q
USING (publication_id, venue, instrument_id, day_bucket, minute_bucket)
WHERE venue = $venue AND day_bucket = $day
GROUP BY publication_id, venue, instrument_id, day_bucket
ORDER BY instrument_id
