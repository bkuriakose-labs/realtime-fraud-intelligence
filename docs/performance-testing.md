# Performance testing

Every number here is reproducible: the command, hardware and date are recorded. A number without a row in this file does not appear in the README.

| Date | Component | Result | Command | Hardware |
| --- | --- | --- | --- | --- |
| 2026-12-14 | Scoring API, 1 client at a time, 1,000 payments | 40 req/s; scoring p50 15.5 ms, p99 20.7 ms; round trip p50 26.1 ms, p95 28.9 ms, p99 35.6 ms | `uvicorn api.app:app --port 8000`, then `python -m api.benchmark --requests 1000 --workers 1 4 8` | Same as below; one API process; Redis and PostgreSQL in Docker Desktop (3 GB, 4 CPUs) on the same laptop |
| 2026-12-14 | Scoring API, 4 clients at once | 90 req/s; scoring p50 25.7 ms, p99 44.4 ms; round trip p50 43.2 ms, p95 54.5 ms, p99 72.3 ms | Same | Same |
| 2026-12-14 | Scoring API, 8 clients at once | 98 req/s; scoring p50 45.9 ms, p99 91.1 ms; round trip p50 78.6 ms, p95 103.3 ms, p99 167.4 ms. One process is saturated at about 100 req/s; extra clients only queue | Same | Same |
| 2026-12-08 | Generator, in-process, no I/O, after ADR 0006 | ~15,600 records/s (200,000 records in 12.8 s); runs vary with laptop load | Same as below | Same as below |
| 2026-12-07 | Generator, in-process, no I/O, after ADR 0005 | ~9,700 records/s (200,000 records in 20.6 s) | Same as below | Same as below |
| 2026-12-06 | Generator, in-process, no I/O (superseded) | ~19,500 records/s (200,000 records in 10.3 s) | Iterate `PaymentSimulator(SimConfig()).events()` and call `to_record()` on each | Intel Core, 8 logical CPUs, Windows 11, Python 3.12.0 |

"Scoring" is the `latency_ms` the API reports. It runs from the start of the request handler until the decision is built, and covers the check for an earlier decision in PostgreSQL, the Redis read, features, the model and the reasons. It excludes the PostgreSQL insert and HTTP handling. "Round trip" is measured by the client and includes everything, over a reused HTTP connection.

Planned: scaling across several API processes, Kafka produce throughput, feature freshness, and the cost per million transactions on AWS.
