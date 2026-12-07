# ADR 0004: Spark Structured Streaming with idempotent writes, not watermark deduplication

- **Status:** accepted
- **Date:** 2026-12-07

## Context

The stream contains duplicates and payments up to 10 minutes late. Spark can also run a micro-batch again after a failure, because `foreachBatch` gives at-least-once delivery. Raw payments and velocity features must still be exact.

| Option | Assessment |
| --- | --- |
| Spark `dropDuplicatesWithinWatermark` + windowed aggregates | Built in, but records later than the watermark are dropped, deduplication state costs memory, and sinks still need to handle a repeated batch. |
| Flink keyed state + transactional sinks | Strong fit for per-event latency. Heavier to run and test beside the rest of the stack on an 8 GB laptop. |
| Spark `foreachBatch` + idempotent sinks | No stream state, nothing dropped for lateness, and a replay is harmless by construction. Latency is bounded by the micro-batch interval. |

## Decision

Use Spark Structured Streaming with `foreachBatch`, and make every write idempotent:

- **Iceberg raw table:** `MERGE` inserts a payment only when its `transaction_id` is absent. A literal event-time range from the batch lets Iceberg skip files that cannot match.
- **Redis features:** one sorted set per card and per device. A payment is one member scored by event time, so writing it again changes nothing. Windows (1, 10 and 60 minutes) are computed at read time.
- **Quarantine table:** records that fail validation are kept with a reason, keyed by Kafka topic, partition and offset.

## Consequences

- The result is effectively-once: processing may repeat, outcomes do not. `tests/integration/test_stream_processor.py` proves it by replaying a whole topic with a fresh checkpoint and comparing every feature with a brute-force calculation.
- Iceberg and Redis are not updated atomically. After a crash between the two writes, Redis lags until Spark retries the batch.
- Features trail payments by up to the 10-second trigger interval plus processing time. Scoring must add the payment being scored itself. If that lag proves too long, Flink is the option to revisit.
- A replay of old payments rewrites old Redis history. Trimming and key expiry clean it up, and reads use an explicit `as_of`, so it does not affect current features.
- Small, frequent commits create many small Iceberg files. Compaction is scheduled for the batch jobs in week 3.
- `MERGE` cost grows with the data in the batch's time range. It has not been benchmarked yet.
