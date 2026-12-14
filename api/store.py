"""Where decisions are kept: one row per payment, written once.

``save`` never overwrites. If a decision for the payment already exists, the stored one comes
back, so a retried request gets the answer it got the first time.
"""

from __future__ import annotations

import json
import threading
from typing import Protocol

COLUMNS = (
    "transaction_id",
    "event_time",
    "scored_at",
    "card_id",
    "device_id",
    "customer_id",
    "amount_minor",
    "score",
    "threshold",
    "decision",
    "model_version",
    "reasons",
    "features",
    "payment",
    "latency_ms",
)
JSON_COLUMNS = ("reasons", "features", "payment")

# Safe to run on every start: creates what is missing, and adds the columns introduced in
# week 5 to a table created in week 4 (rows scored before then keep nulls there).
SCHEMA = """
CREATE TABLE IF NOT EXISTS decisions (
    transaction_id  text PRIMARY KEY,
    event_time      timestamptz NOT NULL,
    scored_at       timestamptz NOT NULL,
    card_id         text NOT NULL,
    amount_minor    bigint NOT NULL,
    score           double precision NOT NULL,
    threshold       double precision NOT NULL,
    decision        text NOT NULL CHECK (decision IN ('approve', 'review')),
    model_version   text NOT NULL,
    reasons         jsonb NOT NULL,
    features        jsonb NOT NULL,
    latency_ms      double precision NOT NULL
);
ALTER TABLE decisions
    ADD COLUMN IF NOT EXISTS device_id   text,
    ADD COLUMN IF NOT EXISTS customer_id text,
    ADD COLUMN IF NOT EXISTS payment     jsonb;
CREATE INDEX IF NOT EXISTS decisions_review_idx
    ON decisions (scored_at DESC) WHERE decision = 'review';
CREATE INDEX IF NOT EXISTS decisions_card_idx ON decisions (card_id, event_time DESC);
CREATE INDEX IF NOT EXISTS decisions_device_idx
    ON decisions (device_id, event_time DESC) WHERE device_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS decisions_scored_idx ON decisions (scored_at DESC);

-- An analyst's verdict on an alert. The latest verdict counts; it can be corrected.
CREATE TABLE IF NOT EXISTS reviews (
    transaction_id  text PRIMARY KEY REFERENCES decisions (transaction_id),
    outcome         text NOT NULL CHECK (outcome IN ('fraud', 'not_fraud')),
    note            text NOT NULL DEFAULT '',
    reviewed_at     timestamptz NOT NULL DEFAULT now()
);
"""


def iso(row: dict) -> dict:
    """Timestamps as ISO 8601 strings, the way the API returns them."""
    for k, v in row.items():
        if hasattr(v, "isoformat"):
            row[k] = v.isoformat()
    return row


class DecisionStore(Protocol):
    def get(self, transaction_id: str) -> dict | None: ...

    def save(self, decision: dict) -> tuple[dict, bool]:
        """Store a decision unless one exists. Returns (stored decision, was it new)."""
        ...

    def ping(self) -> bool: ...


class MemoryStore:
    """For tests and local experiments."""

    def __init__(self) -> None:
        self._rows: dict[str, dict] = {}
        self._lock = threading.Lock()

    def get(self, transaction_id: str) -> dict | None:
        return self._rows.get(transaction_id)

    def save(self, decision: dict) -> tuple[dict, bool]:
        with self._lock:
            existing = self._rows.get(decision["transaction_id"])
            if existing is not None:
                return existing, False
            self._rows[decision["transaction_id"]] = decision
            return decision, True

    def ping(self) -> bool:
        return True


class PostgresStore:
    def __init__(self, url: str, max_size: int = 8) -> None:
        from psycopg.rows import dict_row
        from psycopg_pool import ConnectionPool

        self.pool = ConnectionPool(
            url, min_size=1, max_size=max_size, kwargs={"row_factory": dict_row}, open=True
        )
        with self.pool.connection() as conn:
            conn.execute(SCHEMA)

    def _row(self, row: dict | None) -> dict | None:
        if row is None:
            return None
        return iso(dict(row))

    def get(self, transaction_id: str) -> dict | None:
        with self.pool.connection() as conn:
            row = conn.execute(
                f"SELECT {', '.join(COLUMNS)} FROM decisions WHERE transaction_id = %s",
                (transaction_id,),
            ).fetchone()
        return self._row(row)

    def save(self, decision: dict) -> tuple[dict, bool]:
        values = [json.dumps(decision[c]) if c in JSON_COLUMNS else decision[c] for c in COLUMNS]
        with self.pool.connection() as conn:
            inserted = conn.execute(
                f"INSERT INTO decisions ({', '.join(COLUMNS)}) "
                f"VALUES ({', '.join(['%s'] * len(COLUMNS))}) "
                "ON CONFLICT (transaction_id) DO NOTHING RETURNING transaction_id",
                values,
            ).fetchone()
        if inserted:
            return decision, True
        return self.get(decision["transaction_id"]), False

    def ping(self) -> bool:
        with self.pool.connection() as conn:
            return conn.execute("SELECT 1").fetchone() is not None

    def close(self) -> None:
        self.pool.close()
