"""Integration tests against the docker compose stack.

Run with the stack up:
    docker compose up -d --wait
    FRAUD_STACK=1 pytest -m integration
"""

import json
import os
import urllib.request
import uuid

import pytest

pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(os.environ.get("FRAUD_STACK") != "1", reason="set FRAUD_STACK=1"),
]

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")
CATALOG = os.environ.get("ICEBERG_REST", "http://localhost:8181/v1")


def total_offsets(topic: str) -> int:
    from confluent_kafka import Consumer, TopicPartition

    consumer = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": f"it-{uuid.uuid4()}"})
    try:
        partitions = consumer.list_topics(topic, timeout=10).topics[topic].partitions
        return sum(
            consumer.get_watermark_offsets(TopicPartition(topic, p), timeout=10)[1]
            for p in partitions
        )
    finally:
        consumer.close()


def rest(method: str, path: str, body: dict | None = None) -> dict:
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(f"{CATALOG}{path}", data=data, method=method)
    req.add_header("Content-Type", "application/json")
    with urllib.request.urlopen(req, timeout=30) as resp:
        raw = resp.read()
    return json.loads(raw) if raw else {}


def test_generator_publishes_every_record_to_kafka(capsys):
    from ingestion.generator.__main__ import main

    before_txn = total_offsets("payments.transactions.v1")
    before_lbl = total_offsets("payments.labels.v1")

    main(["--sink", "kafka", "--count", "5000", "--fraud-rate", "0.02", "--bootstrap", BOOTSTRAP])

    summary = capsys.readouterr().err  # "emitted N transactions, M fraud labels"
    labels = int(summary.split(",")[1].split()[0])
    assert total_offsets("payments.transactions.v1") - before_txn == 5000
    assert total_offsets("payments.labels.v1") - before_lbl == labels
    assert labels > 0


def test_iceberg_catalog_writes_table_metadata_to_s3():
    ns = f"it_{uuid.uuid4().hex[:8]}"
    rest("POST", "/namespaces", {"namespace": [ns]})
    try:
        table = rest(
            "POST",
            f"/namespaces/{ns}/tables",
            {
                "name": "t",
                "schema": {
                    "type": "struct",
                    "schema-id": 0,
                    "fields": [{"id": 1, "name": "id", "required": True, "type": "long"}],
                },
            },
        )
        assert table["metadata-location"].startswith(f"s3://warehouse/{ns}/t/metadata/")
        loaded = rest("GET", f"/namespaces/{ns}/tables/t")
        assert loaded["metadata"]["schemas"][0]["fields"][0]["name"] == "id"
        rest("DELETE", f"/namespaces/{ns}/tables/t?purgeRequested=true")
    finally:
        rest("DELETE", f"/namespaces/{ns}")
