# Performance testing

Every number here is reproducible: the command, hardware and date are recorded. A number without a row in this file does not appear in the README.

| Date | Component | Result | Command | Hardware |
| --- | --- | --- | --- | --- |
| 2026-12-06 | Generator, in-process, no I/O | ~19,500 records/s (200,000 records in 10.3 s) | Iterate `PaymentSimulator(SimConfig()).events()` and call `to_record()` on each | Intel Core, 8 logical CPUs, Windows 11, Python 3.12.0 |

Planned: Kafka produce throughput, end-to-end scoring latency (p50/p95/p99), feature freshness, and the cost per million transactions on AWS.
