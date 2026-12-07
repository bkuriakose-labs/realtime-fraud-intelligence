# ADR 0005: Fix the customer's pace and let the population set the stream's speed

- **Status:** accepted
- **Date:** 2026-12-07

## Context

The first generator shared its stream rate among 2,000 customers. At 20 payments per second, that is about 36 payments per customer per hour. Inspecting live features showed the effect: cards with 43 payments in 10 minutes were unremarkable. Velocity, the main signal for card testing, could barely separate fraud from honest traffic, and a model trained on this data would have learned the wrong thing.

Slowing customers down is not enough. If honest customers almost never paid twice in quick succession, any burst would mean fraud, and the problem would be unrealistically easy.

## Decision

- A customer makes about 1.5 payments a day on average, with wide variation between customers. `--eps` changes the number of customers, never their pace.
- Customers are derived from the seed and their index on demand. Only one 8-byte activity weight per customer stays in memory, so the 1.15 million customers behind 20 payments per second fit on a laptop.
- Honest customers also produce bursts: shopping trips (2 to 5 payments, 2 to 20 minutes apart) and in-app purchases (3 to 8 small payments, 15 to 120 seconds apart).

## Result

150,000 events at 20 payments per second, seed 42, skipping the first simulated hour. Share of payments with at least N payments on the same card in the preceding 10 minutes, counting the payment itself:

| N | Honest, before | Card testing, before | Honest, after | Card testing, after |
| --- | --- | --- | --- | --- |
| 3 | 94.1% | 99.0% | 3.6% | 81.1% |
| 5 | 81.6% | 95.7% | 1.3% | 61.7% |
| 8 | 61.2% | 86.7% | 0.1% | 35.1% |

## Consequences

- Velocity is now informative but not sufficient. Honest payments far outnumber fraud, so even a 1.3% honest share yields many false alarms.
- The generator is slower: about 9,700 records per second with the default population, down from about 19,500.
- The pace, burst rates and roughly 1% fraud share are modelling assumptions, not measurements from real payments. The fraud share is deliberately high so that small samples contain enough examples.
- Payments have no daily or weekly rhythm yet.
- Streams generated before this change should not be used for training.
