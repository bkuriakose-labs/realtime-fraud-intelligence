"""Scoring API with a toy model, fakeredis and an in-memory store: no stack needed.

The toy model learns one rule, "a device used by 3 or more cards in 10 minutes is fraud", so
tests can predict its decisions exactly.
"""

import fakeredis
import numpy as np
import pytest
import xgboost as xgb
from fastapi.testclient import TestClient

from api.app import create_app
from api.model import Scorer
from api.store import MemoryStore
from streaming.features import FEATURES, Payment, online_features, write_payments

T = 1_800_000_000_000  # 2027-01-15T08:00:00Z
EVENT_TIME = "2027-01-15T08:00:00Z"
MINUTE = 60_000


@pytest.fixture(scope="module")
def scorer() -> Scorer:
    return toy_scorer()


def toy_scorer() -> Scorer:
    """Also used by the integration tests."""
    rng = np.random.default_rng(7)
    x = np.zeros((2000, len(FEATURES)), dtype=np.float32)
    col = FEATURES.index("device_distinct_cards_10m")
    x[:, col] = rng.integers(0, 6, size=2000)
    x[:, FEATURES.index("amount_minor")] = rng.integers(100, 50_000, size=2000)
    y = (x[:, col] >= 3).astype(int)
    model = xgb.XGBClassifier(n_estimators=30, max_depth=2, learning_rate=0.3)
    model.fit(x, y)
    booster = model.get_booster()
    booster.feature_names = list(FEATURES)
    return Scorer(booster, FEATURES, threshold=0.5, version="test")


@pytest.fixture
def redis():
    return fakeredis.FakeRedis()


@pytest.fixture
def store():
    return MemoryStore()


@pytest.fixture
def client(scorer, redis, store):
    with TestClient(create_app(scorer, redis, store, prefix="feat")) as c:
        yield c


def body(**overrides) -> dict:
    payment = {
        "schema_version": 1,
        "transaction_id": "txn-1",
        "event_time": EVENT_TIME,
        "customer_id": "cus_0123456789ab",
        "card_id": "card_0123456789ab",
        "merchant_id": "mer_0123456789ab",
        "merchant_category": "digital_goods",
        "merchant_country": "NL",
        "amount_minor": 499,
        "currency": "EUR",
        "channel": "ecommerce",
        "device_id": "dev_0123456789ab",
        "ip_country": "NL",
    }
    return {**payment, **overrides}


def test_quiet_payment_is_approved(client):
    r = client.post("/v1/score", json=body())
    assert r.status_code == 200
    d = r.json()
    assert d["decision"] == "approve"
    assert d["score"] < d["threshold"] == 0.5
    assert d["model_version"] == "test"
    assert d["replayed"] is False


def test_device_shared_by_many_cards_is_sent_for_review(client, redis):
    others = [
        Payment(f"old-{i}", T - i * MINUTE, f"card_00000000000{i}", "dev_0123456789ab", 100)
        for i in range(1, 4)
    ]
    write_payments(redis, others)
    d = client.post("/v1/score", json=body()).json()
    assert d["decision"] == "review"
    assert d["features"]["device_distinct_cards_10m"] == 4  # three others plus this card
    assert d["reasons"][0]["code"] == "DEVICE_MANY_CARDS"
    assert (
        d["reasons"][0]["description"] == "Several cards used on this device in the last 10 minutes"
    )


def test_api_features_are_the_training_features(client, redis):
    """Training/serving parity: the API must not compute features its own way."""
    write_payments(redis, [Payment("old-1", T - 2 * MINUTE, "card_0123456789ab", None, 2500)])
    d = client.post("/v1/score", json=body()).json()
    payment = Payment(
        "txn-1", T, "card_0123456789ab", "dev_0123456789ab", 499, "NL", "NL", "digital_goods",
        "ecommerce",
    )  # fmt: skip
    expected = online_features(redis, payment, "feat")
    assert d["features"]["card_count_10m"] == 2
    assert {k: v for k, v in d["features"].items() if v is not None} == {
        k: v for k, v in expected.items() if v == v
    }


def test_retry_returns_the_first_decision(client, redis, store):
    first = client.post("/v1/score", json=body()).json()
    write_payments(  # history changes after the first answer...
        redis,
        [
            Payment(f"x-{i}", T - MINUTE, f"card_00000000000{i}", "dev_0123456789ab", 1)
            for i in range(5)
        ],
    )
    again = client.post("/v1/score", json=body(amount_minor=99_999)).json()
    assert again["replayed"] is True  # ...but a retry gets the stored answer, not a new one
    assert {k: v for k, v in again.items() if k != "replayed"} == {
        k: v for k, v in first.items() if k != "replayed"
    }
    assert store.get("txn-1")["decision"] == first["decision"]


def test_new_card_has_no_usual_amount_and_still_scores(client):
    d = client.post("/v1/score", json=body()).json()
    assert d["features"]["amount_vs_usual"] is None  # NaN in the model, null in JSON
    assert d["features"]["profile_payments"] == 0


def test_card_present_payment_without_device(client):
    r = client.post("/v1/score", json=body(channel="card_present", device_id=None, ip_country=None))
    assert r.status_code == 200
    assert r.json()["features"]["device_count_10m"] == 0


@pytest.mark.parametrize(
    "bad",
    [
        {"card_id": "card_XYZ"},
        {"amount_minor": 0},
        {"amount_minor": 12.5},
        {"event_time": "2027-01-15T08:00:00"},  # no time zone
        {"channel": "phone"},
        {"unexpected": "field"},
    ],
)
def test_invalid_payments_are_rejected(client, bad):
    assert client.post("/v1/score", json=body(**bad)).status_code == 422


def test_feature_store_outage_is_refused_not_guessed(scorer, store):
    server = fakeredis.FakeServer()
    server.connected = False
    down = fakeredis.FakeRedis(server=server)
    with TestClient(create_app(scorer, down, store)) as c:
        r = c.post("/v1/score", json=body())
        assert r.status_code == 503
        assert c.get("/health").status_code == 503
    assert store.get("txn-1") is None


def test_decision_lookup(client):
    assert client.get("/v1/decisions/txn-1").status_code == 404
    client.post("/v1/score", json=body())
    assert client.get("/v1/decisions/txn-1").json()["transaction_id"] == "txn-1"


def test_health_and_model_info(client):
    assert client.get("/health").json() == {
        "status": "ok",
        "model_version": "test",
        "redis": True,
        "postgres": True,
    }
    info = client.get("/v1/model").json()
    assert info["features"] == list(FEATURES)
    assert info["threshold"] == 0.5
