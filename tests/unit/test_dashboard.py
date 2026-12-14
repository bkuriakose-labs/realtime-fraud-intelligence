"""The dashboard is served by the API, and decisions carry what it needs."""

import fakeredis
import pytest
from fastapi.testclient import TestClient

from api.app import create_app
from api.store import MemoryStore
from tests.unit.test_api import body, toy_scorer


@pytest.fixture(scope="module")
def app():
    with TestClient(create_app(toy_scorer(), fakeredis.FakeRedis(), MemoryStore())) as c:
        yield c


def test_dashboard_is_served(app):
    page = app.get("/dashboard/")
    assert page.status_code == 200
    assert "Fraud investigation" in page.text
    for asset in ("app.js", "style.css"):
        assert app.get(f"/dashboard/{asset}").status_code == 200


def test_root_redirects_to_dashboard(app):
    r = app.get("/", follow_redirects=False)
    assert r.status_code in (302, 307)
    assert r.headers["location"] == "/dashboard/"


def test_decision_keeps_payment_for_investigation(app):
    d = app.post("/v1/score", json=body()).json()
    assert d["device_id"] == "dev_0123456789ab"
    assert d["customer_id"] == "cus_0123456789ab"
    assert d["payment"]["merchant_category"] == "digital_goods"
    assert d["payment"]["event_time"].startswith("2027-01-15T08:00:00")


def test_investigation_needs_postgres(app):
    """The in-memory store has no SQL, so the investigation endpoints say so plainly."""
    r = app.get("/v1/alerts")
    assert r.status_code == 501
    assert "PostgreSQL" in r.json()["detail"]


def test_dashboard_never_injects_html():
    """Data reaches the page through textContent only: no innerHTML anywhere."""
    from api.app import DASHBOARD_DIR

    assert ".innerHTML" not in (DASHBOARD_DIR / "app.js").read_text(encoding="utf-8")
