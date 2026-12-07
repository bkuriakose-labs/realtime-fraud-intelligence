"""End-to-end test of the Spark job: Kafka in, Iceberg and Redis out, then a full replay.

Expected values are computed here from the same seeded simulator, by brute force, without
using the code under test.
"""

import itertools
import json
import os
import subprocess
import urllib.request
import uuid
from datetime import datetime
from pathlib import Path

import pytest

from ingestion.generator import PaymentSimulator, SimConfig

pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(os.environ.get("FRAUD_STACK") != "1", reason="set FRAUD_STACK=1"),
]

ROOT = Path(__file__).resolve().parents[2]
BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")
CATALOG = os.environ.get("ICEBERG_REST", "http://localhost:8181/v1")
REDIS = os.environ.get("REDIS_URL", "redis://localhost:6379/0")

COUNT = 5_000
# Deliberately busier than real customers (about one event per second over 2,000 of them), so
# every window holds several payments and the stream outlasts the retained history.
CONFIG = SimConfig(
    seed=11,
    customers=2_000,
    payments_per_customer_per_day=43.2,
    fraud_scenario_rate=0.02,
    duplicate_rate=0.02,
)
WINDOWS_MS = {"1m": 60_000, "10m": 600_000, "60m": 3_600_000}


def rest(method: str, path: str) -> dict:
    req = urllib.request.Request(f"{CATALOG}{path}", method=method)
    with urllib.request.urlopen(req, timeout=30) as resp:
        raw = resp.read()
    return json.loads(raw) if raw else {}


def row_count(namespace: str, table: str) -> int:
    meta = rest("GET", f"/namespaces/{namespace}/tables/{table}")["metadata"]
    current = meta.get("current-snapshot-id")
    for snap in meta.get("snapshots", []):
        if snap["snapshot-id"] == current:
            return int(snap["summary"]["total-records"])
    return 0


def run_job(run_id: str, checkpoint: str) -> str:
    env = {
        "TOPIC": f"it.stream.{run_id}",
        "LABELS_TOPIC": f"it.labels.{run_id}",
        "ICEBERG_NAMESPACE": f"it_{run_id}",
        "REDIS_PREFIX": f"it-{run_id}",
        "CHECKPOINTS": f"/tmp/{checkpoint}",
        "MAX_OFFSETS": "2000",  # several micro-batches, so duplicates can span batches
        "DRAIN": "1",
    }
    flags = [x for k, v in env.items() for x in ("-e", f"{k}={v}")]
    cmd = ["docker", "compose", "--profile", "streaming", "run", "--rm", "-T", *flags, "spark"]
    done = subprocess.run(
        cmd, cwd=ROOT, capture_output=True, text=True, encoding="utf-8", timeout=600
    )
    assert done.returncode == 0, (done.stdout + done.stderr)[-6000:]
    return done.stdout


def event_ms(record: dict) -> int:
    ts = datetime.fromisoformat(record["event_time"])
    return int(ts.timestamp()) * 1000 + ts.microsecond // 1000


def expected_features(records: list[dict], entity: str) -> dict[str, tuple[int, dict]]:
    """Brute force: entity id -> (its latest event time, features as of that time)."""
    own, counterpart = f"{entity}_id", "device_id" if entity == "card" else "card_id"
    other = "devices" if entity == "card" else "cards"
    groups: dict[str, list[dict]] = {}
    for r in records:
        if r[own]:
            groups.setdefault(r[own], []).append(r)
    out = {}
    for entity_id, rows in groups.items():
        as_of = max(event_ms(r) for r in rows)
        f = {}
        for name, width in WINDOWS_MS.items():
            inside = [r for r in rows if as_of - width < event_ms(r) <= as_of]
            f[f"count_{name}"] = len(inside)
            f[f"amount_minor_{name}"] = sum(r["amount_minor"] for r in inside)
            f[f"distinct_{other}_{name}"] = len({r[counterpart] for r in inside} - {None})
        out[entity_id] = (as_of, f)
    return out


@pytest.fixture
def run_id():
    import redis
    from confluent_kafka.admin import AdminClient, NewTopic

    rid = uuid.uuid4().hex[:8]
    admin = AdminClient({"bootstrap.servers": BOOTSTRAP})
    topics = [f"it.stream.{rid}", f"it.labels.{rid}"]
    for f in admin.create_topics([NewTopic(t, num_partitions=3) for t in topics]).values():
        f.result(timeout=30)
    yield rid
    for f in admin.delete_topics(topics).values():
        f.result(timeout=30)
    client = redis.Redis.from_url(REDIS)
    for k in client.scan_iter(f"it-{rid}:*", count=1000):
        client.delete(k)
    ns = f"/namespaces/it_{rid}"
    if [f"it_{rid}"] in rest("GET", "/namespaces")["namespaces"]:
        for t in rest("GET", f"{ns}/tables")["identifiers"]:
            rest("DELETE", f"{ns}/tables/{t['name']}?purgeRequested=true")
        rest("DELETE", ns)


def test_stream_is_exact_and_replay_changes_nothing(run_id):
    import redis
    from confluent_kafka import Producer

    from processing.training_set import load_tables
    from streaming.features import PROFILE_SIZE, read_velocity

    events = list(itertools.islice(PaymentSimulator(CONFIG).events(), COUNT))
    emitted = [e.transaction.to_record() for e in events]
    labels = [e.label.to_record() for e in events if e.label]
    unique = list({r["transaction_id"]: r for r in emitted}.values())
    assert len(unique) < len(emitted), "the test stream must contain duplicates"

    bad = [
        b"not json",
        json.dumps({**emitted[0], "transaction_id": "bad-amount", "amount_minor": 0}).encode(),
        json.dumps({**emitted[0], "transaction_id": "bad-card", "card_id": None}).encode(),
        json.dumps({**emitted[0], "transaction_id": "bad-version", "schema_version": 2}).encode(),
    ]
    producer = Producer({"bootstrap.servers": BOOTSTRAP, "enable.idempotence": True})
    for r in emitted:
        producer.produce(f"it.stream.{run_id}", key=r["card_id"], value=json.dumps(r))
        producer.poll(0)
    for value in bad:
        producer.produce(f"it.stream.{run_id}", value=value)
    for label in [*labels, labels[0]]:  # one label is sent twice
        producer.produce(f"it.labels.{run_id}", value=json.dumps(label))
    assert producer.flush(30) == 0

    client = redis.Redis.from_url(REDIS)
    expected = {entity: expected_features(unique, entity) for entity in ("card", "device")}

    by_card: dict[str, list[tuple[int, str]]] = {}
    for r in unique:
        by_card.setdefault(r["card_id"], []).append((event_ms(r), r["transaction_id"]))

    def check() -> None:
        assert row_count(f"it_{run_id}", "transactions") == len(unique)
        assert row_count(f"it_{run_id}", "quarantine") == len(bad)
        assert row_count(f"it_{run_id}", "labels") == len(labels)
        for card, rows in by_card.items():
            stored = client.zrange(f"it-{run_id}:profile:{card}", 0, -1)
            want = {txn for _, txn in sorted(rows)[-PROFILE_SIZE:]}
            assert {m.decode().split("|")[0] for m in stored} == want, card
        for entity, rows in expected.items():
            for entity_id, (as_of, want) in rows.items():
                got = read_velocity(client, entity, entity_id, as_of, prefix=f"it-{run_id}")
                assert got == want, (entity, entity_id)

    out = run_job(run_id, "first")
    assert out.count("payments batch ") >= 2, "expected several micro-batches"
    check()

    # Training reads the same tables through PyIceberg.
    payments, stored_labels = load_tables(f"it_{run_id}")
    assert set(payments["transaction_id"]) == {r["transaction_id"] for r in unique}
    assert len(stored_labels) == len(labels)

    # A fresh checkpoint makes Spark reprocess the whole topic from the beginning.
    run_job(run_id, "replay")
    check()
