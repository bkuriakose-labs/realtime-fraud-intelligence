# streaming

The stream processor reads payments and fraud labels from Kafka, writes both to Iceberg, and keeps feature histories in Redis. Duplicates, late events and replays do not change the result; [ADR 0004](../docs/architecture-decisions/0004-idempotent-writes-over-watermark-dedup.md) explains how.

| File | Purpose |
| --- | --- |
| `job.py` | Spark Structured Streaming job |
| `features.py` | Every feature definition, shared by the stream processor, training and the future scoring API |
| `show.py` | Prints the busiest cards or devices from Redis |

```bash
docker compose --profile streaming up -d --build
docker compose logs -f spark                      # one line per micro-batch
pip install -r requirements-streaming.txt
python -m streaming.show --entity device
```
