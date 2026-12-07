# processing

| File | Purpose |
| --- | --- |
| `training_set.py` | Rebuilds features from Iceberg as they were when each payment arrived, and splits data by time ([ADR 0006](../docs/architecture-decisions/0006-point-in-time-training.md)) |
| `compact.py` | Merges the small files the stream writes and expires old snapshots (a Spark job; the command is in the file) |
