

https://github.com/user-attachments/assets/cc7c7f0f-e511-415c-ba0b-c02537a80110

# Real-Time Financial Risk & Fraud Intelligence

A streaming fraud-detection platform for card payments: it scores each transaction as it happens, flags connected suspicious accounts, and gives investigators the evidence behind every alert.

Payment platforms must stop fraud **without slowing legitimate customers**. That makes this a data-engineering problem as much as an ML one. Features must be fresh within seconds, late and duplicate events must not distort them, labels arrive weeks after the payment, and every decision must be explainable to an investigator and a regulator.

> **Status: week 5 of 8; v1 runs end to end.** A simulated payment stream is scored live by an explained model, and investigators work the alerts in a dashboard. Production hardening (replays, monitoring, graph features, cloud deployment) follows; see [Roadmap](#roadmap). This README only claims what the repo demonstrates today.

## Architecture

```mermaid
flowchart LR
    G[Payment gateway<br/>simulated] -->|1. score| API[Scoring API<br/>FastAPI + XGBoost]
    G -->|2. publish<br/>payments.transactions.v1| K[(Kafka)]
    G -->|payments.labels.v1<br/>delayed ground truth| K
    K --> S[Stream processor<br/>Spark Structured Streaming]
    S -->|card + device history| R[(Redis)]
    S -->|payments, labels, quarantine| I[(Iceberg on S3)]
    R -->|online features| API
    API -->|decisions| P[(PostgreSQL)]
    I --> T[Point-in-time training<br/>MLflow registry]
    T -->|champion model| API
    P --> UI[Investigation dashboard<br/>served by the API]
    UI -->|analyst verdicts| P
```

Details: [docs/architecture.md](docs/architecture.md) · decisions: [docs/architecture-decisions/](docs/architecture-decisions/)

## What works today

**A realistic, deterministic payment stream** ([ingestion/generator](ingestion/generator/)). It deliberately contains the things that break naive pipelines:

| Property | How it is modelled | Why it matters downstream |
| --- | --- | --- |
| Late arrivals | ~2% of records reach the stream 30 s to 10 min after `event_time` | Windowed features must use event time, not arrival time |
| Duplicates | ~0.2% of records are emitted twice with the same `transaction_id` | Deduplication; effectively-once feature updates |
| Delayed labels | Fraud labels go to a separate topic, available 1 to 30 days after the payment | Training must respect `label_available_at`, or it leaks the future |
| Realistic pace | Customers average 1.5 payments a day; a faster stream means more customers ([ADR 0005](docs/architecture-decisions/0005-realistic-customer-pace.md)) | Bursts stand out, so velocity features carry signal |
| Hard negatives | ~3% of legitimate payments happen abroad; honest customers also go on shopping trips, make quick in-app purchases, buy from foreign websites and use new devices | No single sign may mean fraud |
| Card testing | Bursts of 5 to 15 tiny online payments, often followed by a large cash-out | Needs per-card velocity features |
| Account takeover | Larger purchases than usual, often from a new device or country, sometimes from the victim's own device | Needs device history and per-customer spend baselines |
| Mule rings | 3 to 6 accounts share one device and buy gift cards at one merchant within 10 minutes | Needs graph features across accounts |

**Data contracts** ([ingestion/schemas](ingestion/schemas/)) are JSON Schemas for both topics. Money is an integer in minor units, never a float, and CI validates the generator against both contracts.

**A stream processor whose results survive duplicates, late events and replays** ([streaming](streaming/)). Spark Structured Streaming writes payments and fraud labels to Iceberg. In Redis it keeps 1, 10 and 60-minute velocity features per card and per device, plus each card's recent history. Every write is idempotent, so reprocessing a whole topic changes nothing, and invalid records go to a quarantine table with a reason. See [ADR 0004](docs/architecture-decisions/0004-idempotent-writes-over-watermark-dedup.md).

**A baseline model trained only on what was known at the time** ([ml](ml/), [processing](processing/)). Training and serving share one feature definition, and tests prove that training features match what Redis would have served. On simulated payments from after the training date, the model catches 97.5% of fraudulent payments while wrongly flagging 0.12% of honest ones; simple hand-written rules catch 62.0% and wrongly flag 1.27%. Simulated fraud is tidier than real fraud, so read the [model card](docs/model-card.md) with the numbers. See also [ADR 0006](docs/architecture-decisions/0006-point-in-time-training.md).

**A scoring API that explains every decision** ([api](api/)). For each payment it reads the card's and device's recent history from Redis with the same feature code training uses, scores it with the model version promoted to `champion`, and answers `approve` or `review`. The answer comes with up to three reasons in plain language, such as "Several cards used on this device in the last 10 minutes", taken from the features that raised the score. Each decision is written once to PostgreSQL with its score, model version and every feature value. A retried request gets the same answer back, and if Redis is down the API refuses to score rather than guess. See [ADR 0007](docs/architecture-decisions/0007-scoring-api.md).

**An investigation dashboard** ([frontend](frontend/)), served by the API at `/dashboard`. Analysts see the alert queue, and for each alert the score against the threshold, the signals that raised it, the card's and device's other payments, and the cards linked through shared devices, which makes a mule ring visible. They record a verdict (fraud or false alarm), stored apart from the model's decision. It is plain HTML and JavaScript with no build step. See [ADR 0008](docs/architecture-decisions/0008-investigation-dashboard.md) and the [demo runbook](docs/demo.md).

![Investigation dashboard](docs/images/dashboard.png)

**Local infrastructure** ([docker-compose.yml](docker-compose.yml)) runs Kafka (KRaft, no ZooKeeper), PostgreSQL, Redis, an S3-compatible object store ([RustFS](https://github.com/rustfs/rustfs); see [ADR 0003](docs/architecture-decisions/0003-rustfs-as-local-s3.md)) and an Iceberg REST catalog. No cloud account is needed.

**CI** ([.github/workflows/ci.yml](.github/workflows/ci.yml)) runs lint plus unit and contract tests. It then starts the full stack and runs integration tests: every generated record must land in Kafka, an Iceberg table must be created with its metadata written to S3, and the Spark job must produce exactly the expected rows and features, before and after a full replay.

### Measured so far

| Measurement | Result | Setup |
| --- | --- | --- |
| Generator throughput, single process, no I/O | ~9,700 to 15,600 records/s across runs, depending on laptop load | Intel Core (8 logical CPUs), Windows 11, Python 3.12, 200,000 records |
| Scoring API, one client | Round trip p50 26 ms, p99 36 ms; 40 payments/s | Same laptop; one API process; Redis and PostgreSQL in Docker; 1,000 payments |
| Scoring API, 8 clients at once | ~100 payments/s before requests queue; round trip p50 79 ms, p99 167 ms | Same |
| Live run through the gateway | 4,000 payments at 20/s; scoring p50 19.5 ms; 1.7% sent for review | Same; Spark stream processor running |
| Demo run, scored live (labels recovered by replaying the simulator) | 62,337 payments at 20/s, 9.6% of them fraud (fraud rate raised for the demo). 90.2% of fraud caught; 84.9% of alerts were fraud; 1.70% of honest payments flagged, against 0.12% offline, mostly cards with no history ([ADR 0008](docs/architecture-decisions/0008-investigation-dashboard.md#what-the-live-run-showed)) | Same; `--eps 20 --fraud-rate 0.02` |

Every other performance claim waits for a benchmark in [docs/performance-testing.md](docs/performance-testing.md).

## Quickstart

Requires Python 3.12. Docker is needed only for the Kafka path; give it at least 3 GB of memory to run Spark.

```bash
python -m venv .venv
source .venv/bin/activate          # Windows PowerShell: .\.venv\Scripts\Activate.ps1
pip install -r requirements-dev.txt -r requirements-ml.txt -r requirements-streaming.txt -r requirements-api.txt
pytest -q

# 1,000 transactions to the terminal
python -m ingestion.generator --count 1000

# files: sample-data/generated/transactions.jsonl + labels.jsonl
python -m ingestion.generator --count 50000 --sink jsonl

# live stream into Kafka at wall-clock pace
docker compose up -d
pip install -r requirements-kafka.txt -r requirements-streaming.txt
docker compose --profile streaming build
FRAUD_STACK=1 pytest -m integration                    # Windows: $env:FRAUD_STACK=1; pytest -m integration
docker compose --profile streaming up -d --build       # Spark stream processor
python -m ingestion.generator --sink kafka --realtime --eps 20 --count 0

# in a second terminal
pip install -r requirements-streaming.txt
python -m streaming.show --entity device               # live features from Redis
docker compose --profile tools up -d                   # Kafka UI on http://localhost:8088
```

To train the model, follow the steps in the [model card](docs/model-card.md#reproduce). Then serve it:

```bash
pip install -r requirements-api.txt
python -m ml.promote                                    # newest model version goes live
uvicorn api.app:app --port 8000                         # docs at http://127.0.0.1:8000/docs
python -m api.benchmark                                 # latency and throughput
python -m ingestion.generator --sink gateway --realtime --eps 20 --count 0   # live data
```

Then open the dashboard at http://127.0.0.1:8000/. To record a walkthrough, follow [docs/demo.md](docs/demo.md).

A small ready-made sample lives in [sample-data/demo](sample-data/demo/).

## Roadmap

**v1: end to end (weeks 1–5)**
- [x] Synthetic payment stream with late, duplicate and labelled fraud events
- [x] Data contracts and contract tests
- [x] Local stack: Kafka, PostgreSQL, Redis, S3 (RustFS), Iceberg
- [x] CI with integration tests against the running stack
- [x] Stream processor: dedup, event-time velocity features per card and device in Redis
- [x] Raw and quarantine tables in Iceberg
- [x] Effectively-once results, proven with a replay test
- [x] Point-in-time-correct training set and XGBoost baseline tracked in MLflow
- [x] Scoring API with per-decision reason codes
- [x] Investigation dashboard: alerts, the evidence behind each one, linked accounts, analyst verdicts
- [x] Architecture diagram, demo runbook
- [ ] Demo video

**v2: what production would demand (weeks 6–8)**
- [ ] Event replay from Iceberg to rebuild features
- [ ] Feature-freshness and model-drift monitoring
- [ ] Account graph: connected-component features for mule rings
- [ ] Latency and throughput benchmarks; Terraform for AWS; Kubernetes on kind

## Limitations

The data is synthetic. Patterns are modelled on publicly described fraud types, but real distributions differ, and any model metric here measures the simulator, not real fraud.
