# Sample data

`demo/` holds 3,000 transactions and their fraud labels, generated with:

```bash
python -m ingestion.generator --count 3000 --fraud-rate 0.02 --sink jsonl --out sample-data/demo
```

The fraud rate is raised for the demo. The default stream is about 1% fraud. Larger runs write to `sample-data/generated/`, which git ignores.
