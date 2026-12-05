# ADR 0002: Synthetic stream with labels on a separate, delayed topic

- **Status:** accepted
- **Date:** 2026-12-06

## Context

Public fraud datasets are static tables. They have no event stream, no late or duplicate records, and labels attached to every row at payment time. A platform built on them never meets the problems that make real-time fraud systems hard, and models trained on them leak future information.

## Decision

- Generate a deterministic (seeded) synthetic stream that includes late arrivals, duplicates, legitimate travel abroad, and three fraud patterns: card testing, account takeover and mule rings.
- Put no label on the transaction record. Ground truth goes to `payments.labels.v1`, only for fraud, with a `label_available_at` 1 to 30 days after the payment, as chargebacks are.
- Express amounts as integer minor units, with the currency stated.
- Make JSON Schema contracts the source of truth for both topics, with CI validating the generator against them.

## Consequences

- The pipeline must handle event time, dedup and point-in-time-correct training from day one.
- Results measure the simulator, not real-world fraud, and the README says so.
- Changing a contract means a new topic version (`v2`), not an in-place edit.
