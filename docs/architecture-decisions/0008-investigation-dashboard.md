# ADR 0008: Investigation dashboard served by the API, verdicts in PostgreSQL

- **Status:** accepted
- **Date:** 2026-12-14

## Context

An alert is only useful if an analyst can quickly see why it fired, what else the card and device did, and which other accounts are connected, and can then record a verdict. Week 5 adds that screen. Four choices shape it.

## Decision

- **Plain HTML, CSS and JavaScript, served by the scoring API at `/dashboard`.** No React, no Node, no build step. The screen is one page with a queue and a detail view; a framework would add a toolchain and a second deployable without adding anything an investigator would see. Data reaches the page only through `textContent` and attributes, never `innerHTML`, so a merchant name or note can never run as code. A unit test checks this.
- **The investigation reads the decisions table, not Iceberg.** Each decision now also stores the device, customer and the full payment as received. The evidence for an alert (the card's and device's other payments, and linked accounts) comes from indexed queries on that table, over 24 hours before to 1 hour after the payment. It shows what the model saw, at the speed an analyst needs. Iceberg stays the source for training and replays.
- **Linked accounts are two hops: this card, its devices, and every card that used those devices.** That is a SQL query, not a graph database. It is enough to make a mule ring visible on screen. Connected-component features that the model itself uses are a v2 item.
- **Verdicts are their own table, `reviews`, one row per alert.** A later verdict replaces an earlier one, so a mistake can be corrected. Decisions are never updated: what the model said and what the analyst concluded stay separate, and verdicts can later be joined in as faster labels than the delayed ground truth.
- **A gateway mode in the generator gives the demo live data.** `--sink gateway` scores each payment with the API, then publishes it to Kafka, in the order a real authorisation happens. If the API cannot answer, the payment is still published.

## How it is checked

- Unit tests: the dashboard and its files are served, `/` redirects to it, decisions carry the payment, and the investigation endpoints answer 501 without PostgreSQL rather than failing obscurely.
- Integration tests with real Redis and PostgreSQL: an alert stays in the open queue until reviewed; a second verdict replaces the first; the detail view returns the linked cards and the device's activity; unknown transactions give 404; invalid verdicts give 422; stats count recent decisions.
- A live run: 4,000 payments at 20 per second through the gateway, viewed in the dashboard.

## What the live run showed

About 1.7% of live payments were sent for review, against 0.12% false alerts in the offline evaluation. More than half of the live alerts had "Amount is unusual for this card" as the main reason, with low scores (about 0.3) on cards with almost no history. A live run starts with nearly empty history in Redis, so most cards look new. The offline evaluation used months of history. The remaining alerts were the simulated fraud patterns (bursts of tiny payments, many cards on one device), scored 0.93 and above. Rebuilding features from Iceberg before going live (v2, "event replay") is the fix; until then the gap is documented rather than hidden.

**Update, 15 December 2026: "cold start" was only part of the story.** The recorded demo ran 53 minutes (62,337 payments, `--eps 20 --fraud-rate 0.02`) and sent 10.2% for review, with no decline over time. The fraud labels for that run were recovered by replaying the deterministic simulator, which reproduced every one of its transaction ids:

| | Demo run | Offline test |
| --- | --- | --- |
| Payments that were fraud | 9.6% (rate raised for the demo) | 0.9% |
| Fraud caught | 90.2% | 97.5% |
| Alerts that were fraud | 84.9% | 88.1% |
| Honest payments flagged | 1.70% | 0.12% |

- Most alerts were real fraud. The high alert rate comes from the demo's fraud rate, not from false alarms.
- The false-alarm gap is real, and it comes from cards with no history: 1.74% of those honest payments were flagged, against 0.27% of cards with history. With `--eps 20` the simulator sizes its population at 1.15 million customers, so 97% of demo payments came from a card never seen before, and that does not fade within an hour. In training, only 0.14% of rows had no card history (177 rows, 5 of them fraud), and the offline test set had none, so the offline numbers never measured this case.
- Two bugs found and fixed:
  - Reasons described a missing value as a comparison. 5,704 alerts said "Amount is unusual for this card" on cards with no history. They now say "No payment history on this card".
  - Runs with the same seed shared transaction ids: 23,565 demo ids matched ids in the stored history, and the insert-if-new MERGE would keep the old row and drop the new one. Ids are now unique to the whole simulator configuration. The generator prints that configuration at start, so any run can be replayed to recover its labels.

## Consequences

- The dashboard needs the PostgreSQL store. With the in-memory store (unit tests) the investigation endpoints return 501.
- Storing the payment makes each decision row larger. The day-partitioning noted in ADR 0007 applies.
- There is no login. The dashboard is for local demos; any deployment would put it behind the organisation's single sign-on and record who gave each verdict.
