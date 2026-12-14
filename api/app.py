"""Scoring API: ``uvicorn api.app:app``.

For each payment: read the card's and device's recent history from Redis, build features with
the same code training used, score with the champion model, explain the score, and record the
decision in Postgres. The stream processor stays the only writer of Redis, so the API sees
history with the same short delay the model was trained with (ADR 0006, ADR 0007).
"""

from __future__ import annotations

import math
import os
import time
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from pathlib import Path
from typing import Literal

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import RedirectResponse
from fastapi.staticfiles import StaticFiles
from pydantic import AwareDatetime, BaseModel, ConfigDict, Field

from api.investigation import router as investigation_router
from api.reasons import top_reasons
from streaming.features import DEFAULT_PREFIX, Payment, online_features

DASHBOARD_DIR = Path(__file__).resolve().parent.parent / "frontend"

CATEGORY = Literal[
    "grocery", "fuel", "restaurants", "fashion", "electronics", "travel", "digital_goods",
    "gift_cards",
]  # fmt: skip


class PaymentIn(BaseModel):
    """A payment as defined by ingestion/schemas/transaction.v1.schema.json."""

    model_config = ConfigDict(extra="forbid")

    schema_version: Literal[1] = 1
    transaction_id: str = Field(min_length=1, max_length=64)
    event_time: AwareDatetime
    customer_id: str = Field(pattern=r"^cus_[0-9a-f]{12}$")
    card_id: str = Field(pattern=r"^card_[0-9a-f]{12}$")
    merchant_id: str = Field(pattern=r"^mer_[0-9a-f]{12}$")
    merchant_category: CATEGORY
    merchant_country: str = Field(pattern=r"^[A-Z]{2}$")
    amount_minor: int = Field(ge=1)
    currency: str = Field(pattern=r"^[A-Z]{3}$")
    channel: Literal["card_present", "ecommerce", "wallet"]
    device_id: str | None = Field(default=None, pattern=r"^dev_[0-9a-f]{12}$")
    ip_country: str | None = Field(default=None, pattern=r"^[A-Z]{2}$")

    def to_payment(self) -> Payment:
        return Payment(
            transaction_id=self.transaction_id,
            event_ms=int(self.event_time.timestamp() * 1000),
            card_id=self.card_id,
            device_id=self.device_id,
            amount_minor=self.amount_minor,
            ip_country=self.ip_country,
            merchant_country=self.merchant_country,
            merchant_category=self.merchant_category,
            channel=self.channel,
        )


def _clean(value: float) -> float | None:
    """JSON and Postgres have no NaN; a missing feature is stored as null."""
    return None if isinstance(value, float) and math.isnan(value) else value


def decide(payment: PaymentIn, features: dict[str, float], scorer, started: float) -> dict:
    score, contributions = scorer.score(features)
    decision = "review" if score > scorer.threshold else "approve"
    return {
        "transaction_id": payment.transaction_id,
        "event_time": payment.event_time.astimezone(UTC).isoformat(),
        "scored_at": datetime.now(UTC).isoformat(),
        "card_id": payment.card_id,
        "device_id": payment.device_id,
        "customer_id": payment.customer_id,
        "amount_minor": payment.amount_minor,
        "score": round(score, 6),
        "threshold": scorer.threshold,
        "decision": decision,
        "model_version": str(scorer.version),
        "reasons": [r.as_dict() for r in top_reasons(contributions, features)],
        "features": {k: _clean(v) for k, v in features.items()},
        "payment": payment.model_dump(mode="json"),
        "latency_ms": round((time.perf_counter() - started) * 1000, 3),
    }


def create_app(scorer=None, redis_client=None, store=None, prefix: str | None = None) -> FastAPI:
    """Build the app. Anything not passed in is created from environment variables at start."""

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        s = app.state
        if s.scorer is None:
            from api.model import load_scorer

            s.scorer = load_scorer(os.environ.get("MODEL_ALIAS", "champion"))
        if s.redis is None:
            import redis

            s.redis = redis.Redis.from_url(os.environ.get("REDIS_URL", "redis://127.0.0.1:6379/0"))
        if s.store is None:
            from api.store import PostgresStore

            s.store = PostgresStore(
                os.environ.get(
                    "DATABASE_URL", "postgresql://fraud:fraud-local-only@127.0.0.1:5432/fraud"
                )
            )
        yield
        if hasattr(s.store, "close"):
            s.store.close()

    app = FastAPI(
        title="Fraud scoring API",
        version="1.0",
        description="Scores card payments with the champion fraud model and explains each score.",
        lifespan=lifespan,
    )
    app.state.scorer = scorer
    app.state.redis = redis_client
    app.state.store = store
    app.state.prefix = prefix or os.environ.get("REDIS_PREFIX", DEFAULT_PREFIX)

    @app.post("/v1/score")
    def score(payment: PaymentIn, request: Request) -> dict:
        started = time.perf_counter()
        s = request.app.state
        existing = s.store.get(payment.transaction_id)
        if existing is not None:
            return {**existing, "replayed": True}
        try:
            features = online_features(s.redis, payment.to_payment(), s.prefix)
        except Exception as exc:  # Redis down: refuse rather than guess with empty history
            raise HTTPException(503, f"feature store unavailable: {type(exc).__name__}") from exc
        decision = decide(payment, features, s.scorer, started)
        stored, new = s.store.save(decision)
        return {**stored, "replayed": not new}

    @app.get("/v1/decisions/{transaction_id}")
    def get_decision(transaction_id: str, request: Request) -> dict:
        found = request.app.state.store.get(transaction_id)
        if found is None:
            raise HTTPException(404, "no decision for this transaction")
        return found

    @app.get("/v1/model")
    def model_info(request: Request) -> dict:
        sc = request.app.state.scorer
        return {"version": sc.version, "threshold": sc.threshold, "features": list(sc.features)}

    app.include_router(investigation_router)
    app.mount("/dashboard", StaticFiles(directory=DASHBOARD_DIR, html=True), name="dashboard")

    @app.get("/", include_in_schema=False)
    def root() -> RedirectResponse:
        return RedirectResponse("/dashboard/")

    @app.get("/health")
    def health(request: Request) -> dict:
        s = request.app.state
        checks = {}
        for name, probe in (("redis", s.redis.ping), ("postgres", s.store.ping)):
            try:
                checks[name] = bool(probe())
            except Exception:
                checks[name] = False
        if not all(checks.values()):
            raise HTTPException(503, {"status": "degraded", **checks})
        return {"status": "ok", "model_version": s.scorer.version, **checks}

    return app


app = create_app()
