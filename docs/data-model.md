# Data model

## Stream contracts

[transaction.v1](../ingestion/schemas/transaction.v1.schema.json) and [label.v1](../ingestion/schemas/label.v1.schema.json).

## Iceberg tables (namespace `payments`)

| Table | One row per | Partitioning | Notes |
| --- | --- | --- | --- |
| `transactions` | `transaction_id` | `days(event_time)` | All contract fields except `schema_version`, plus `kafka_time` (when the record reached Kafka; simulated arrival time for generated data) |
| `labels` | `transaction_id` | none | `fraud_pattern` and `label_available_at`; only fraudulent payments have a row |
| `quarantine` | Kafka topic, partition, offset | none | `reason` and the untouched `raw_value` |

The stream processor checks JSON shape, types, required fields, `schema_version` and a positive amount. ID patterns and category lists are enforced on the producer side by the contract tests.

## Online features (Redis)

Keys are `feat:card:<card_id>`, `feat:device:<device_id>` and `feat:profile:<card_id>`. Each is a sorted set with one member per payment, scored by event time in milliseconds. Card and device histories cover 75 minutes; a profile holds the card's last 50 payments.

[streaming/features.py](../streaming/features.py) computes these for the 1, 10 and 60 minutes up to a given `as_of` time:

| Feature | Card | Device | Signal |
| --- | --- | --- | --- |
| `count_*` | yes | yes | Card testing: many payments in a short time |
| `amount_minor_*` | yes | yes | Cash-out after testing or takeover |
| `distinct_devices_*` | yes | | A card suddenly used from new devices |
| `distinct_cards_*` | | yes | Mule ring: many cards on one device |

From the profile: `amount_vs_usual`, `new_device`, `new_ip_country` and `profile_payments`. These target account takeover.
