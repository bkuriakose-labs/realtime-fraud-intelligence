import itertools
import json
from collections import Counter
from pathlib import Path

import pytest
from jsonschema import Draft202012Validator

from ingestion.generator import PaymentSimulator, SimConfig

SCHEMAS = Path(__file__).resolve().parents[2] / "ingestion" / "schemas"


def take(n: int, **overrides):
    return list(itertools.islice(PaymentSimulator(SimConfig(**overrides)).events(), n))


@pytest.fixture(scope="module")
def stream():
    return take(30_000)


def validator(name: str) -> Draft202012Validator:
    schema = json.loads((SCHEMAS / name).read_text(encoding="utf-8"))
    return Draft202012Validator(schema, format_checker=Draft202012Validator.FORMAT_CHECKER)


def test_same_seed_same_stream():
    a = [e.transaction.to_record() for e in take(500, seed=7)]
    b = [e.transaction.to_record() for e in take(500, seed=7)]
    assert a == b


def test_different_seed_different_stream():
    a = [e.transaction.transaction_id for e in take(50, seed=1)]
    b = [e.transaction.transaction_id for e in take(50, seed=2)]
    assert a != b


def test_transactions_match_contract(stream):
    v = validator("transaction.v1.schema.json")
    for e in stream[:5_000]:
        v.validate(e.transaction.to_record())


def test_labels_match_contract(stream):
    v = validator("label.v1.schema.json")
    labels = [e.label for e in stream if e.label]
    assert labels
    for label in labels:
        v.validate(label.to_record())


def test_card_present_has_no_device_or_ip(stream):
    for e in stream:
        t = e.transaction
        if t.channel == "card_present":
            assert t.device_id is None and t.ip_country is None
        else:
            assert t.device_id and t.ip_country


def test_fraud_share_is_realistic(stream):
    originals = [e for e in stream if not e.is_duplicate]
    share = sum(e.label is not None for e in originals) / len(originals)
    assert 0.003 < share < 0.03, share


def test_all_fraud_patterns_appear(stream):
    patterns = Counter(e.label.fraud_pattern for e in stream if e.label)
    assert set(patterns) == {"card_testing", "account_takeover", "mule_ring"}


def test_labels_arrive_after_the_payment(stream):
    for e in stream:
        if e.label:
            assert e.label.label_available_at > e.transaction.event_time


def test_some_records_arrive_late(stream):
    lateness = [(e.emitted_at - e.transaction.event_time).total_seconds() for e in stream]
    assert all(x >= 0 for x in lateness)
    assert sum(x >= 30 for x in lateness) > 0.005 * len(stream)


def test_event_time_is_out_of_order_on_the_stream(stream):
    times = [e.transaction.event_time for e in stream]
    assert any(later < earlier for earlier, later in itertools.pairwise(times))


def test_emission_order_is_monotonic(stream):
    emitted = [e.emitted_at for e in stream]
    assert emitted == sorted(emitted)


def test_duplicates_share_id_and_carry_no_label(stream):
    dups = [e for e in stream if e.is_duplicate]
    assert dups
    originals = {e.transaction.transaction_id: e for e in stream if not e.is_duplicate}
    for d in dups:
        assert d.label is None
        if d.transaction.transaction_id in originals:
            assert originals[d.transaction.transaction_id].transaction == d.transaction


def test_card_testing_uses_small_amounts(stream):
    small = [
        e.transaction.amount_minor
        for e in stream
        if e.label
        and e.label.fraud_pattern == "card_testing"
        and e.transaction.merchant_category == "digital_goods"
    ]
    assert small and max(small) <= 300


def test_mule_ring_members_share_a_device():
    # Rings unfold over ten simulated minutes; the shared stream is too short to hold
    # many whole rings, so this test uses its own fraud-heavy stream.
    by_device: dict[str, set[str]] = {}
    for e in take(30_000, fraud_scenario_rate=0.02):
        if e.label and e.label.fraud_pattern == "mule_ring":
            by_device.setdefault(e.transaction.device_id, set()).add(e.transaction.customer_id)
    assert by_device
    assert any(len(customers) >= 3 for customers in by_device.values())
