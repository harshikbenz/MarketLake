# Phase 0 solutions

1. At 10:01:09 T1 still costs 100, so VWAP is 3020/30. At 10:01:10 it costs
   102 and VWAP is 3040/30. Both have 30 units because the correction only changes price.
2. Inside the test class, reuse T2's tombstone shape with T1's identity and original
   event fields. Revision 2 supersedes T1.1. No current upserts remain.

   ```python
   cutoff = END + 10_000_000_000
   last = dict(CORRECTION, operation="RETRACT", revision=2, received_ts_ns=cutoff,
               trade_price=None, trade_qty=None)
   self.assertIsNone(totals(resolve([*ROWS, last], cutoff)))
   ```

3. Rebuild 10:00 from remaining trades and 10:02 with T1. Updating only 10:02
   double counts T1. After T2's retraction remove the 10:00 bar. Both minutes
   affect the same UTC day. Recheck its open, close, active minutes and sums.
4. A collector may have a message that the pipeline has yet to make available.
   Pin an actual publication and preserve both timestamps, transformation version
   and input history. A downloaded archive cannot prove historical arrival.
