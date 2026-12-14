"""Scoring API against real Redis and Postgres (toy model; the trained one is not in CI).

Run with the stack up:
    docker compose up -d --wait
    FRAUD_STACK=1 pytest -m integration
"""

import os
import uuid
from concurrent.futures import ThreadPoolExecutor

import pytest

pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(os.environ.get("FRAUD_STACK") != "1", reason="set FRAUD_STACK=1"),
]

REDIS_URL = os.environ.get("REDIS_URL", "redis://127.0.0.1:6379/0")
DATABASE_URL = os.environ.get(
    "DATABASE_URL", "postgresql://fraud:fraud-local-only@127.0.0.1:5432/fraud"
)


@pytest.fixture(scope="module")
def stack():
    import redis
    from fastapi.testclient import TestClient

    from api.app import create_app
    from api.store import PostgresStore
    from tests.unit.test_api import toy_scorer

    prefix = f"it-{uuid.uuid4().hex[:8]}"
    r = redis.Redis.from_url(REDIS_URL)
    store = PostgresStore(DATABASE_URL)
    scorer = toy_scorer()
    with TestClient(create_app(scorer, r, store, prefix=prefix)) as client:
        yield client, r, store, prefix
    for k in r.scan_iter(f"{prefix}:*"):
        r.delete(k)


def payment(txn: str, device: str = "dev_0123456789ab") -> dict:
    from tests.unit.test_api import body

    return body(transaction_id=txn, device_id=device)


def test_decision_is_stored_in_postgres_with_reasons(stack):
    from streaming.features import Payment, write_payments
    from tests.unit.test_api import MINUTE, T

    client, r, store, prefix = stack
    device = f"dev_{uuid.uuid4().hex[:12]}"
    write_payments(
        r,
        [Payment(f"o-{i}", T - i * MINUTE, f"card_00000000000{i}", device, 50) for i in (1, 2, 3)],
        prefix,
    )
    txn = f"it-{uuid.uuid4()}"
    d = client.post("/v1/score", json=payment(txn, device)).json()
    assert d["decision"] == "review"
    row = store.get(txn)
    assert row["decision"] == "review"
    assert row["reasons"][0]["code"] == "DEVICE_MANY_CARDS"
    assert row["features"]["amount_vs_usual"] is None  # NaN stored as null, not rejected


def test_concurrent_retries_store_one_decision(stack):
    """Eight copies of the same request at once: one row, and every caller sees it."""
    client, _, store, _ = stack
    txn = f"it-{uuid.uuid4()}"
    with ThreadPoolExecutor(8) as pool:
        answers = list(
            pool.map(lambda _: client.post("/v1/score", json=payment(txn)).json(), range(8))
        )
    assert sum(not a["replayed"] for a in answers) == 1
    assert len({(a["score"], a["scored_at"]) for a in answers}) == 1
    with store.pool.connection() as conn:
        count = conn.execute(
            "SELECT count(*) AS n FROM decisions WHERE transaction_id = %s", (txn,)
        ).fetchone()["n"]
    assert count == 1
