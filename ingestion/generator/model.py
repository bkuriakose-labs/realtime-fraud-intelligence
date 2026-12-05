"""Wire records for the payments stream.

Two record types travel separately, as they do in a real payments platform:

* ``Transaction``: what the authorisation system sees at payment time. It carries no label.
* ``FraudLabel``: ground truth that arrives later (chargebacks, confirmed fraud reports).
  Only fraudulent transactions get one; a transaction without a label is legitimate.
"""

from __future__ import annotations

from dataclasses import asdict, dataclass
from datetime import datetime

TRANSACTION_SCHEMA_VERSION = 1
LABEL_SCHEMA_VERSION = 1


def _iso(ts: datetime) -> str:
    return ts.isoformat(timespec="milliseconds").replace("+00:00", "Z")


@dataclass(frozen=True, slots=True)
class Transaction:
    transaction_id: str
    event_time: datetime
    customer_id: str
    card_id: str
    merchant_id: str
    merchant_category: str
    merchant_country: str
    amount_minor: int
    currency: str
    channel: str
    device_id: str | None
    ip_country: str | None

    def to_record(self) -> dict:
        record = {"schema_version": TRANSACTION_SCHEMA_VERSION, **asdict(self)}
        record["event_time"] = _iso(self.event_time)
        return record


@dataclass(frozen=True, slots=True)
class FraudLabel:
    transaction_id: str
    fraud_pattern: str
    label_available_at: datetime

    def to_record(self) -> dict:
        record = {"schema_version": LABEL_SCHEMA_VERSION, **asdict(self)}
        record["label_available_at"] = _iso(self.label_available_at)
        return record


@dataclass(frozen=True, slots=True)
class Emitted:
    """One message leaving the generator.

    ``emitted_at`` is when the record reaches the stream; it can trail ``event_time``
    (late arrival). ``label`` is set only on the first emission of a fraudulent transaction.
    """

    emitted_at: datetime
    transaction: Transaction
    label: FraudLabel | None
    is_duplicate: bool
