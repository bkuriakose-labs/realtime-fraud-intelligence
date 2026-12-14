# Architecture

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

## Flow

1. **Ingestion.** The generator publishes transactions to `payments.transactions.v1`, keyed by `card_id` so each card's events stay ordered within one partition. Fraud labels go to `payments.labels.v1`, each with the time it becomes available. In gateway mode it first asks the scoring API for a decision, as a payment gateway would before accepting a payment.
2. **Stream processing.** One Spark job validates records, deduplicates on `transaction_id`, writes payments and fraud labels to Iceberg, and keeps card, device and profile histories in Redis by event time. All writes are idempotent (ADR 0004). Invalid records go to a quarantine table.
3. **Scoring.** The API reads online features from Redis with the same code training uses, scores with the model version promoted to `champion`, and returns `approve` or `review` with reason codes. Every decision is written once to PostgreSQL with the payment, the feature values and the model version used; a retried request gets the stored decision back (ADR 0007).
4. **Training and evaluation.** Training sets are built from Iceberg as of each transaction's `event_time`, joining only labels whose `label_available_at` had passed at training time. Runs and models are tracked in MLflow (ADR 0006).
5. **Investigation.** The API serves a dashboard at `/dashboard`. It lists alerts and shows the reasons, the card's and device's other payments, and linked accounts (cards that shared a device with this card) behind each one. Analysts' verdicts go to a separate `reviews` table (ADR 0008).

## Topics

| Topic | Key | Partitions (local) | Contract |
| --- | --- | --- | --- |
| `payments.transactions.v1` | `card_id` | 6 | [transaction.v1.schema.json](../ingestion/schemas/transaction.v1.schema.json) |
| `payments.labels.v1` | `card_id` | 6 | [label.v1.schema.json](../ingestion/schemas/label.v1.schema.json) |

## PostgreSQL tables

| Table | Key | Written by | Holds |
| --- | --- | --- | --- |
| `decisions` | `transaction_id` | Scoring API, once per payment | Score, threshold, decision, model version, reasons, every feature value, the payment, latency |
| `reviews` | `transaction_id` | Dashboard, one verdict per alert (replaceable) | `fraud` or `not_fraud`, note, time |

## Time

Each record has three times, and the platform never mixes them:

- `event_time`: when the payment happened. Features and windows use this.
- emission or arrival time: when the record reached Kafka. It is used only to measure lateness and freshness.
- `label_available_at`: when the truth became known. Training must not use a label before this time.
