# api

Scoring API: for each card payment, returns `approve` or `review`, a fraud score, and the reasons behind it, and records the decision in PostgreSQL. It also serves the investigation dashboard and its endpoints. Design: [ADR 0007](../docs/architecture-decisions/0007-scoring-api.md), [ADR 0008](../docs/architecture-decisions/0008-investigation-dashboard.md).

| File | Purpose |
| --- | --- |
| `app.py` | FastAPI app: validation, features from Redis, scoring, decision |
| `model.py` | Loads the `champion` model and its threshold from MLflow |
| `reasons.py` | Turns per-feature contributions into plain-language reason codes |
| `store.py` | Decisions and verdicts in PostgreSQL; decisions written once per payment |
| `investigation.py` | Alerts, the evidence for one, verdicts, live stats |
| `benchmark.py` | Latency and throughput against a running API |

## Run it

```bash
pip install -r requirements-ml.txt -r requirements-streaming.txt -r requirements-api.txt
docker compose up -d --wait redis postgres
python -m ml.train          # once; see docs/model-card.md
python -m ml.promote        # make the newest model version the one served
uvicorn api.app:app --port 8000
```

Interactive docs: http://127.0.0.1:8000/docs · dashboard: http://127.0.0.1:8000/

## Endpoints

| Method | Path | Returns |
| --- | --- | --- |
| `POST` | `/v1/score` | The decision for one payment ([transaction.v1](../ingestion/schemas/transaction.v1.schema.json) format) |
| `GET` | `/v1/decisions/{transaction_id}` | A stored decision |
| `GET` | `/v1/model` | The served model version, threshold and features |
| `GET` | `/health` | 200 when Redis and PostgreSQL answer, otherwise 503 |
| `GET` | `/v1/alerts?status=open\|reviewed\|all` | Payments sent for review, newest first, with the main reason and any verdict |
| `GET` | `/v1/alerts/{transaction_id}` | One decision with its evidence: the card's and device's payments, linked accounts |
| `POST` | `/v1/alerts/{transaction_id}/review` | Record a verdict: `{"outcome": "fraud" \| "not_fraud", "note": "..."}` |
| `GET` | `/v1/stats?minutes=60` | Counts, latency and per-minute totals for the dashboard |
| `GET` | `/dashboard/` | The investigation dashboard |

Example answer for a card-testing payment: one device had tried eight cards in three minutes.

```json
{
  "transaction_id": "f8a58bba-0740-4799-a3d6-29e9bafd163a",
  "decision": "review",
  "score": 0.999659,
  "threshold": 0.1181,
  "model_version": "2",
  "reasons": [
    {"code": "DEVICE_VELOCITY", "description": "Many payments from this device in the last 60 minutes", "impact": 3.22},
    {"code": "AMOUNT", "description": "Payment amount", "impact": 2.40},
    {"code": "AMOUNT_UNUSUAL", "description": "Amount is unusual for this card", "impact": 2.01}
  ],
  "latency_ms": 11.1,
  "replayed": false
}
```

The full answer also holds every feature value, the event and scoring times, the card and the amount.

## Configuration

| Variable | Default |
| --- | --- |
| `REDIS_URL` | `redis://127.0.0.1:6379/0` |
| `DATABASE_URL` | `postgresql://fraud:fraud-local-only@127.0.0.1:5432/fraud` |
| `MLFLOW_TRACKING_URI` | `sqlite:///mlflow.db` |
| `MODEL_ALIAS` | `champion` |
| `REDIS_PREFIX` | `feat` |
