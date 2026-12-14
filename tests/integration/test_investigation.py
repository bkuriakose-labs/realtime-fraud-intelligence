"""Investigation endpoints against real Redis and Postgres (toy model).

Run with the stack up:
    docker compose up -d --wait
    FRAUD_STACK=1 pytest -m integration
"""

import os
import uuid

import pytest

from tests.integration.test_scoring_api import stack  # noqa: F401  (shared fixture)

pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(os.environ.get("FRAUD_STACK") != "1", reason="set FRAUD_STACK=1"),
]


def hexid(prefix: str) -> str:
    return f"{prefix}_{uuid.uuid4().hex[:12]}"


@pytest.fixture
def ring(stack):  # noqa: F811
    """Three cards share one device, then a fourth card uses it: the fourth is an alert."""
    from streaming.features import Payment, write_payments
    from tests.unit.test_api import EVENT_TIME, MINUTE, T, body

    client, r, _, prefix = stack
    device = hexid("dev")
    cards = [hexid("card") for _ in range(4)]
    # The stream processor is the only Redis writer; here the test plays its part.
    write_payments(
        r,
        [Payment(f"rp-{i}", T - MINUTE, card, device, 50) for i, card in enumerate(cards[:3])],
        prefix,
    )
    for card in cards[:3]:
        client.post(
            "/v1/score",
            json=body(transaction_id=f"it-{uuid.uuid4()}", card_id=card, device_id=device),
        )
    txn = f"it-{uuid.uuid4()}"
    d = client.post(
        "/v1/score",
        json=body(transaction_id=txn, card_id=cards[3], device_id=device, event_time=EVENT_TIME),
    ).json()
    assert d["decision"] == "review"
    return client, txn, cards, device


def test_alert_is_queued_until_reviewed(ring):
    client, txn, *_ = ring
    open_ids = [a["transaction_id"] for a in client.get("/v1/alerts?limit=500").json()]
    assert txn in open_ids

    r = client.post(f"/v1/alerts/{txn}/review", json={"outcome": "fraud", "note": "ring"})
    assert r.status_code == 200
    assert r.json()["outcome"] == "fraud"

    open_ids = [a["transaction_id"] for a in client.get("/v1/alerts?limit=500").json()]
    reviewed = client.get("/v1/alerts?status=reviewed&limit=500").json()
    assert txn not in open_ids
    mine = next(a for a in reviewed if a["transaction_id"] == txn)
    assert mine["outcome"] == "fraud"
    assert mine["top_reason"]["code"] == "DEVICE_MANY_CARDS"
    assert mine["merchant_category"] == "digital_goods"


def test_a_later_verdict_replaces_the_first(ring):
    client, txn, *_ = ring
    client.post(f"/v1/alerts/{txn}/review", json={"outcome": "fraud"})
    client.post(f"/v1/alerts/{txn}/review", json={"outcome": "not_fraud", "note": "customer ok"})
    d = client.get(f"/v1/alerts/{txn}").json()["decision"]
    assert (d["outcome"], d["note"]) == ("not_fraud", "customer ok")


def test_detail_shows_linked_cards_and_device_activity(ring):
    client, txn, cards, device = ring
    detail = client.get(f"/v1/alerts/{txn}").json()
    assert detail["decision"]["payment"]["device_id"] == device
    assert {link["card_id"] for link in detail["links"]} == set(cards)
    assert {link["device_id"] for link in detail["links"]} == {device}
    assert len(detail["device_activity"]) == 4
    assert [r["card_id"] for r in detail["card_activity"]] == [cards[3]]


def test_unknown_transaction_is_404(stack):  # noqa: F811
    client, *_ = stack
    assert client.get("/v1/alerts/nope-404").status_code == 404
    r = client.post("/v1/alerts/nope-404/review", json={"outcome": "fraud"})
    assert r.status_code == 404


def test_bad_verdict_is_rejected(ring):
    client, txn, *_ = ring
    r = client.post(f"/v1/alerts/{txn}/review", json={"outcome": "maybe"})
    assert r.status_code == 422


def test_stats_count_recent_decisions(ring):
    client, *_ = ring
    st = client.get("/v1/stats?minutes=5").json()
    assert st["scored"] >= 4
    assert st["alerts"] >= 1
    assert st["latency_p50"] is not None
    assert sum(m["scored"] for m in st["per_minute"]) == st["scored"]
