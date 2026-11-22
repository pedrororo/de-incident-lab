# 02 - Solution: Consumer lag and a rebalance storm

## 1. Detect

Lag alert (lag > N for 10 min, or time-to-drain growing); rebalance-rate metric; repeated `REVOKED` logs.

## 2. Diagnose

Batch time = 500 records x 50 ms = 25 s > `max.poll.interval.ms` = 7 s, so the member is
evicted mid-batch, its partitions move, the commit fails and another member re-does the work - which
also exceeds the interval. Lag grows while CPU looks busy (pure waste).

## 3. Fix

Pick one or more, explaining the trade-off:
* Bound the batch: `max_poll_records`/`num_messages` = interval / (per-record time x 2) (`recommend_max_poll_records`).
* Make the slow call async/batched or move enrichment to a downstream step (Spark job / lookup table).
* Raise `max.poll.interval.ms` only with a reason (it also delays detection of really stuck consumers).
* Use `partition.assignment.strategy=cooperative-sticky` and static membership to reduce stop-the-world rebalances.

## 4. Validate

`make reset-02`, produce 3000 again, `make lag` drains to 0 with a stable CONSUMER-ID.

## 5. Prevent

Alert on lag + time-to-drain, not only lag; load-test the consumer with production per-record latency; config review rule: batch_time x 2 < max.poll.interval.ms.

## 6. Communicate (postmortem summary)

Impact: postings delayed up to H hours. Root cause: synchronous enrichment made batches exceed the poll interval -> rebalance storm. Fix: smaller batches + async enrichment. Follow-ups: lag SLO alert, load test.
