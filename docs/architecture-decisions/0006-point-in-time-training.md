# ADR 0006: Train only on what was known at the time

- **Status:** accepted
- **Date:** 2026-12-08

## Context

Fraud models often look better offline than in production because training saw information that scoring never has. There are three common causes: features that include payments which had not arrived yet, labels that had not been reported yet, and separate feature code for training and serving.

## Decision

- **One feature definition.** `feature_vector` in `streaming/features.py` computes every model feature. Training calls it on history rebuilt from Iceberg; scoring will call it on history read from Redis.
- **Features as of arrival.** Payments are replayed in arrival order (the Kafka timestamp). A payment sees only those that had arrived at least 10 seconds earlier, which allows for the stream processor's micro-batch interval, plus itself.
- **Labels as of the training date.** Training and validation use only reports available by then. Payments from the last 30 days before that date are left out, because their fraud may still be unreported.
- **Test on the future.** Test data is everything after the training date, scored with the eventual truth. The alert threshold comes from validation data, never from test data.

## How it is checked

- `test_training_features_equal_what_redis_would_have_served` replays a stream into Redis and into the training code, and requires every feature to be identical.
- `test_features_do_not_change_when_the_future_is_removed` deletes later arrivals and requires earlier rows to stay the same.
- `test_split_uses_only_labels_known_at_training_time` covers late reports and the 30-day gap.

## A shortcut we found in the simulator

The first model caught 99.7% of fraudulent payments. Its top feature was a mismatch between internet country and merchant country. Honest simulated customers almost never bought from foreign websites and never used a new device, while fraudsters nearly always did both. The model had learned how the data was generated.

The simulator now gives honest customers foreign shops, VPNs, unseen devices and shared household devices, and lets fraudsters use local addresses, local shops and hijacked devices. These rates were chosen once, before retraining, and not tuned to reach a particular score. Results are in the [model card](../model-card.md).

## Consequences

- The model is trained on data at least 30 days old, so it reacts slowly to new fraud patterns.
- Feature code is plain Python, replayed in order. 569,000 payments take about a minute on a laptop; much larger histories would need a distributed version that passes the same parity test.
- The 10-second lag is an assumption until feature freshness is measured.
