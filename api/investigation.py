"""Investigation endpoints behind the dashboard: alerts, the evidence for one, verdicts.

Everything here reads the ``decisions`` table the scoring API writes, plus analysts' verdicts
in ``reviews``. It needs PostgreSQL. "Linked accounts" means cards and devices that shared a
device with the alerted card within 24 hours of the payment, as scored by this API.
"""

from __future__ import annotations

from typing import Literal

from fastapi import APIRouter, HTTPException, Query, Request
from pydantic import BaseModel, Field

from api.store import iso

router = APIRouter(prefix="/v1", tags=["investigation"])

WINDOW = "interval '24 hours'"
AFTER = "interval '1 hour'"


class Verdict(BaseModel):
    outcome: Literal["fraud", "not_fraud"]
    note: str = Field(default="", max_length=2000)


def _pool(request: Request):
    pool = getattr(request.app.state.store, "pool", None)
    if pool is None:
        raise HTTPException(501, "investigation needs the PostgreSQL decision store")
    return pool


@router.get("/alerts")
def alerts(
    request: Request,
    status: Literal["open", "reviewed", "all"] = "open",
    limit: int = Query(50, ge=1, le=500),
) -> list[dict]:
    """Payments sent for review, newest first."""
    where = {
        "open": "AND r.outcome IS NULL",
        "reviewed": "AND r.outcome IS NOT NULL",
        "all": "",
    }[status]
    with _pool(request).connection() as conn:
        rows = conn.execute(
            f"""
            SELECT d.transaction_id, d.event_time, d.scored_at, d.card_id, d.device_id,
                   d.amount_minor, d.score, d.reasons -> 0 AS top_reason,
                   d.payment ->> 'currency' AS currency,
                   d.payment ->> 'merchant_category' AS merchant_category,
                   d.payment ->> 'channel' AS channel,
                   r.outcome, r.reviewed_at
            FROM decisions d LEFT JOIN reviews r USING (transaction_id)
            WHERE d.decision = 'review' {where}
            ORDER BY d.scored_at DESC
            LIMIT %s
            """,
            (limit,),
        ).fetchall()
    return [iso(dict(r)) for r in rows]


@router.get("/alerts/{transaction_id}")
def alert_detail(transaction_id: str, request: Request) -> dict:
    """One decision with its evidence: the card's and device's activity, and linked accounts."""
    with _pool(request).connection() as conn:
        d = conn.execute(
            "SELECT d.*, r.outcome, r.note, r.reviewed_at "
            "FROM decisions d LEFT JOIN reviews r USING (transaction_id) "
            "WHERE d.transaction_id = %s",
            (transaction_id,),
        ).fetchone()
        if d is None:
            raise HTTPException(404, "no decision for this transaction")
        at = {"card": d["card_id"], "device": d["device_id"], "t": d["event_time"]}
        activity = f"""
            SELECT transaction_id, event_time, card_id, device_id, amount_minor, decision, score,
                   payment ->> 'merchant_category' AS merchant_category,
                   payment ->> 'ip_country' AS ip_country,
                   payment ->> 'currency' AS currency
            FROM decisions
            WHERE {{col}} = %(v)s
              AND event_time BETWEEN %(t)s - {WINDOW} AND %(t)s + {AFTER}
            ORDER BY event_time DESC
            LIMIT 30
        """
        card_activity = conn.execute(
            activity.format(col="card_id"), {"v": at["card"], "t": at["t"]}
        ).fetchall()
        device_activity = (
            conn.execute(
                activity.format(col="device_id"), {"v": at["device"], "t": at["t"]}
            ).fetchall()
            if at["device"]
            else []
        )
        links = conn.execute(
            f"""
            WITH span AS (
                SELECT * FROM decisions
                WHERE device_id IS NOT NULL
                  AND event_time BETWEEN %(t)s - {WINDOW} AND %(t)s + {AFTER}
            ),
            devices AS (SELECT DISTINCT device_id FROM span WHERE card_id = %(card)s),
            cards AS (
                SELECT DISTINCT card_id FROM span
                WHERE device_id IN (SELECT device_id FROM devices)
            )
            SELECT s.card_id, s.device_id, count(*) AS payments, max(s.score) AS max_score,
                   bool_or(s.decision = 'review') AS any_review,
                   bool_or(r.outcome = 'fraud') AS confirmed_fraud
            FROM span s LEFT JOIN reviews r USING (transaction_id)
            WHERE s.card_id IN (SELECT card_id FROM cards)
            GROUP BY s.card_id, s.device_id
            ORDER BY payments DESC
            LIMIT 80
            """,
            at,
        ).fetchall()
    return {
        "decision": iso(dict(d)),
        "card_activity": [iso(dict(r)) for r in card_activity],
        "device_activity": [iso(dict(r)) for r in device_activity],
        "links": [dict(r) for r in links],
    }


@router.post("/alerts/{transaction_id}/review")
def review(transaction_id: str, verdict: Verdict, request: Request) -> dict:
    """Record an analyst's verdict. A later verdict replaces an earlier one."""
    with _pool(request).connection() as conn:
        exists = conn.execute(
            "SELECT 1 FROM decisions WHERE transaction_id = %s", (transaction_id,)
        ).fetchone()
        if exists is None:
            raise HTTPException(404, "no decision for this transaction")
        row = conn.execute(
            """
            INSERT INTO reviews (transaction_id, outcome, note) VALUES (%s, %s, %s)
            ON CONFLICT (transaction_id) DO UPDATE
                SET outcome = EXCLUDED.outcome, note = EXCLUDED.note, reviewed_at = now()
            RETURNING *
            """,
            (transaction_id, verdict.outcome, verdict.note),
        ).fetchone()
    return iso(dict(row))


@router.get("/stats")
def stats(request: Request, minutes: int = Query(60, ge=1, le=1440)) -> dict:
    """What the API did in the last few minutes, by scoring time."""
    since = f"now() - make_interval(mins => {int(minutes)})"
    with _pool(request).connection() as conn:
        totals = conn.execute(
            f"""
            SELECT count(*) AS scored,
                   count(*) FILTER (WHERE d.decision = 'review') AS alerts,
                   count(*) FILTER (WHERE d.decision = 'review' AND r.outcome IS NULL) AS open,
                   count(*) FILTER (WHERE r.outcome = 'fraud') AS confirmed_fraud,
                   count(*) FILTER (WHERE r.outcome = 'not_fraud') AS false_alarms,
                   percentile_cont(0.5) WITHIN GROUP (ORDER BY d.latency_ms) AS latency_p50,
                   percentile_cont(0.99) WITHIN GROUP (ORDER BY d.latency_ms) AS latency_p99
            FROM decisions d LEFT JOIN reviews r USING (transaction_id)
            WHERE d.scored_at > {since}
            """
        ).fetchone()
        per_minute = conn.execute(
            f"""
            SELECT date_trunc('minute', scored_at) AS minute, count(*) AS scored,
                   count(*) FILTER (WHERE decision = 'review') AS alerts
            FROM decisions WHERE scored_at > {since}
            GROUP BY 1 ORDER BY 1
            """
        ).fetchall()
    return {
        "minutes": minutes,
        **dict(totals),
        "per_minute": [iso(dict(r)) for r in per_minute],
    }
