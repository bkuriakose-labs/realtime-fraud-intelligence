# ADR 0007: How the scoring API decides, explains and records

- **Status:** accepted
- **Date:** 2026-12-14

## Context

The model from ADR 0006 has to answer one question per payment, quickly and in a way an investigator can check later: approve it, or send it for review, and why. Four choices shape that answer.

## Decision

- **Features come from Redis through `online_features`**, the same function that training's parity test checks. The API never computes a feature its own way. The stream processor stays the only writer of Redis, so the API sees history with the same short delay that training assumed (ADR 0006). If the API also wrote each payment to Redis, live features would be fresher than the ones the model learned from, and burst counts would be higher than any it saw in training.
- **Only an explicitly promoted model is served.** Training registers each run as a new version of `fraud-scorer`. `python -m ml.promote` gives one version the `champion` alias, and the API loads `models:/fraud-scorer@champion` together with the threshold that the same run logged. A new model never goes live just because it was trained, and every decision records the version that made it.
- **Two outcomes, not three.** A score above the threshold means `review`; anything else is `approve`. The threshold was chosen on validation data to keep false alerts under 0.1%. There is no `decline`, because no threshold for blocking a payment outright has been validated.
- **Reasons are the features that raised the score.** XGBoost's per-feature contributions (SHAP values, in log-odds) are computed for each payment. Features that pushed the score up by at least 0.05 become reason codes, one per code, strongest first, at most three. A test fails if a model feature has no plain-language reason.
- **One decision per payment, written once.** Decisions go to PostgreSQL keyed by `transaction_id`, using `INSERT … ON CONFLICT DO NOTHING`. A retried request gets the stored decision back, marked `replayed`, even if the card's history has changed since. Each row keeps the score, threshold, model version, reasons, every feature value and the scoring time, so any decision can be explained later.
- **No guessing when the feature store is down.** If Redis cannot be read, the API returns 503 instead of scoring with empty history, which would make every payment look like a new card. What the payment system does then (retry, or fall back to rules) is its decision, not the model's.

## How it is checked

- Unit tests use a toy model with one known rule, fakeredis and an in-memory store. They cover the decision, the reasons, training/serving feature parity, retries, invalid payments and a Redis outage.
- Integration tests use real Redis and PostgreSQL. Eight identical requests sent at once must leave exactly one row, and every caller must get that row back.
- `python -m api.benchmark` measures latency and throughput against a running API; results are in [performance-testing.md](../performance-testing.md).

## Consequences

- Scoring needs Redis and PostgreSQL to be up. That is a deliberate trade for consistent features and a complete audit trail.
- Writing every feature value makes each row about 1 KB. At high volume, this table would be partitioned by day and archived.
- The API runs as one process. On a laptop it handled about 100 requests per second before requests queued. Scaling out means running more copies, which is safe because the only shared state is in Redis and PostgreSQL.
