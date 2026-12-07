# Data model

## Stream contracts

[transaction.v1](../ingestion/schemas/transaction.v1.schema.json) and [label.v1](../ingestion/schemas/label.v1.schema.json).

## Iceberg tables (namespace `payments`)

| Table | One row per | Partitioning | Notes |
| --- | --- | --- | --- |
| `transactions` | `transaction_id` | `days(event_time)` | All contract fields except `schema_version`, plus `kafka_time` (when the record reached Kafka) |
| `transactions_quarantine` | Kafka topic, partition, offset | none | `reason` and the untouched `raw_value` |

The stream processor checks JSON shape, types, required fields, `schema_version` and a positive amount. ID patterns and category lists are enforced on the producer side by the contract tests.

## Online features (Redis)

Keys are `vel:card:<card_id>` and `vel:device:<device_id>`. Each is a sorted set with one member per payment, scored by event time in milliseconds. History covers 75 minutes.

[streaming/velocity.py](../streaming/velocity.py) computes these for the 1, 10 and 60 minutes up to a given `as_of` time:

| Feature | Card | Device | Signal |
| --- | --- | --- | --- |
| `count_*` | yes | yes | Card testing: many payments in a short time |
| `amount_minor_*` | yes | yes | Cash-out after testing or takeover |
| `distinct_devices_*` | yes | | A card suddenly used from new devices |
| `distinct_cards_*` | | yes | Mule ring: many cards on one device |
