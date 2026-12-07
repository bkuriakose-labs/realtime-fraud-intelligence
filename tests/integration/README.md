# tests/integration

These tests run against the docker compose stack. They are skipped unless `FRAUD_STACK=1` is set, and CI runs them on every push.

```bash
docker compose up -d --wait
docker compose --profile streaming build
FRAUD_STACK=1 pytest -m integration
```
