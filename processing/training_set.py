"""Point-in-time-correct training data, rebuilt from Iceberg.

Two rules keep the future out:

* features use only payments that had *arrived* when this one was scored, minus the stream
  processor's lag, whatever their event time says;
* labels count only if they were available at the training date, and the most recent payments
  are left out because their fraud may not have been reported yet.
"""

from __future__ import annotations

import os
from bisect import insort
from collections import deque
from dataclasses import dataclass

import numpy as np
import pandas as pd

from streaming.features import FEATURES, PROFILE_SIZE, RETENTION_MS, Payment, feature_vector

# Features in Redis trail the stream by up to one 10-second micro-batch.
DEFAULT_LAG_MS = 10_000
LABEL_MATURITY = pd.Timedelta(days=30)
WARMUP = pd.Timedelta(days=7)
VALID_PERIOD = pd.Timedelta(days=5)


def load_tables(namespace: str = "payments") -> tuple[pd.DataFrame, pd.DataFrame]:
    """Read payments and labels from the Iceberg catalog of the local stack."""
    from pyiceberg.catalog import load_catalog

    catalog = load_catalog(
        "lake",
        **{
            "type": "rest",
            "uri": os.environ.get("ICEBERG_REST", "http://localhost:8181"),
            "s3.endpoint": os.environ.get("S3_ENDPOINT", "http://localhost:9000"),
            "s3.access-key-id": os.environ.get("AWS_ACCESS_KEY_ID", "s3-local"),
            "s3.secret-access-key": os.environ.get("AWS_SECRET_ACCESS_KEY", "s3-local-only"),
            "s3.region": os.environ.get("AWS_REGION", "eu-west-1"),
            "s3.path-style-access": "true",
        },
    )
    payments = catalog.load_table(f"{namespace}.transactions").scan().to_pandas()
    labels = catalog.load_table(f"{namespace}.labels").scan().to_pandas()
    return payments, labels


class KnownHistory:
    """In-memory twin of the Redis histories, with the same retention rules."""

    def __init__(self) -> None:
        self.card: dict[str, list[tuple]] = {}
        self.device: dict[str, list[tuple]] = {}
        self.profile: dict[str, list[tuple]] = {}

    def add(self, p: Payment) -> None:
        device = p.device_id or ""
        head = (p.event_ms, p.transaction_id, p.amount_minor)
        self._add_recent(self.card.setdefault(p.card_id, []), (*head, device))
        if device:
            self._add_recent(self.device.setdefault(device, []), (*head, p.card_id))
        rows = self.profile.setdefault(p.card_id, [])
        insort(rows, (*head, device, p.ip_country or ""))
        del rows[:-PROFILE_SIZE]

    @staticmethod
    def _add_recent(rows: list[tuple], row: tuple) -> None:
        insort(rows, row)
        cutoff = row[0] - RETENTION_MS
        while rows[0][0] <= cutoff:
            del rows[0]

    def features(self, p: Payment) -> dict[str, float]:
        return feature_vector(
            p,
            self.card.get(p.card_id, ()),
            self.device.get(p.device_id or "", ()),
            self.profile.get(p.card_id, ()),
        )


def _millis(series: pd.Series) -> np.ndarray:
    return series.dt.tz_convert("UTC").dt.as_unit("ms").astype("int64").to_numpy()


def to_payments(df: pd.DataFrame) -> list[Payment]:
    def text(name: str) -> list:
        return df[name].astype(object).where(df[name].notna(), None).tolist()

    return [
        Payment(*row)
        for row in zip(
            text("transaction_id"),
            _millis(df["event_time"]).tolist(),
            text("card_id"),
            text("device_id"),
            df["amount_minor"].tolist(),
            text("ip_country"),
            text("merchant_country"),
            text("merchant_category"),
            text("channel"),
            strict=True,
        )
    ]


def point_in_time_features(payments: pd.DataFrame, lag_ms: int = DEFAULT_LAG_MS) -> pd.DataFrame:
    """Replay payments in arrival order and compute what scoring would have seen.

    Returns the features plus ``transaction_id`` and ``event_time``, in arrival order.
    """
    df = payments.sort_values(["kafka_time", "transaction_id"], ignore_index=True)
    arrivals = _millis(df["kafka_time"]).tolist()
    history = KnownHistory()
    waiting: deque[tuple[int, Payment]] = deque()
    out = np.empty((len(df), len(FEATURES)), dtype=np.float32)
    for i, (arrival, p) in enumerate(zip(arrivals, to_payments(df), strict=True)):
        while waiting and waiting[0][0] <= arrival - lag_ms:
            history.add(waiting.popleft()[1])
        out[i] = list(history.features(p).values())
        waiting.append((arrival, p))
    result = pd.DataFrame(out, columns=list(FEATURES))
    result["transaction_id"] = df["transaction_id"]
    result["event_time"] = df["event_time"]
    return result


@dataclass(frozen=True)
class Split:
    train: pd.DataFrame
    valid: pd.DataFrame
    test: pd.DataFrame


def split_by_time(
    features: pd.DataFrame,
    labels: pd.DataFrame,
    as_of: pd.Timestamp,
    warmup: pd.Timedelta = WARMUP,
    valid_period: pd.Timedelta = VALID_PERIOD,
) -> Split:
    """Split as if the model were trained at ``as_of`` and then used on what came after.

    * train and validation: payments at least 30 days old at ``as_of``, labelled only with
      reports available by then;
    * test: payments after ``as_of``, labelled with the eventual truth;
    * the first days are skipped, because card profiles are still empty.
    """
    mature_end = as_of - LABEL_MATURITY
    begin = features["event_time"].min() + warmup
    if not begin < mature_end - valid_period:
        raise ValueError("not enough history before as_of for training and validation")

    def labelled(rows: pd.DataFrame, known: pd.DataFrame) -> pd.DataFrame:
        pattern = rows["transaction_id"].map(known.set_index("transaction_id")["fraud_pattern"])
        return rows.assign(fraud_pattern=pattern, is_fraud=pattern.notna().astype(int))

    known = labels[labels["label_available_at"] <= as_of]
    t = features["event_time"]
    return Split(
        train=labelled(features[(t >= begin) & (t < mature_end - valid_period)], known),
        valid=labelled(features[(t >= mature_end - valid_period) & (t < mature_end)], known),
        test=labelled(features[t >= as_of], labels),
    )
