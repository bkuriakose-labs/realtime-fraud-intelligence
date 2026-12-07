"""Velocity features in Redis: exact, by event time, and safe to write twice.

Each card and each device has one sorted set. A payment is one member, scored by its event
time in milliseconds. Writing the same payment again replaces the same member, so duplicates
and replays cannot change a feature. Late payments land at their true position in time.

Windows are computed at read time over ``(as_of - window, as_of]``. History is kept for the
longest window plus 15 minutes, measured from the newest payment in each write.

No Spark imports: the stream processor writes with this module and the scoring API reads
with it, so both sides share one definition of every feature.
"""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass

WINDOWS_MS = {"1m": 60_000, "10m": 600_000, "60m": 3_600_000}
RETENTION_MS = WINDOWS_MS["60m"] + 900_000
DEFAULT_PREFIX = "vel"
SEP = "|"


@dataclass(frozen=True)
class Payment:
    transaction_id: str
    event_ms: int
    card_id: str
    device_id: str | None
    amount_minor: int


def key(prefix: str, entity: str, entity_id: str) -> str:
    return f"{prefix}:{entity}:{entity_id}"


def write_payments(client, payments: Iterable[Payment], prefix: str = DEFAULT_PREFIX) -> int:
    """Add payments to their card and device histories. Returns the number of payments."""
    members: dict[str, dict[str, int]] = {}
    count = 0
    for p in payments:
        count += 1
        # The last part is the "other side": devices seen on a card, cards seen on a device.
        card_member = SEP.join((p.transaction_id, str(p.amount_minor), p.device_id or ""))
        members.setdefault(key(prefix, "card", p.card_id), {})[card_member] = p.event_ms
        if p.device_id:
            device_member = SEP.join((p.transaction_id, str(p.amount_minor), p.card_id))
            members.setdefault(key(prefix, "device", p.device_id), {})[device_member] = p.event_ms
    if not members:
        return 0
    pipe = client.pipeline(transaction=False)
    for k, scored in members.items():
        pipe.zadd(k, scored)
        pipe.zremrangebyscore(k, "-inf", max(scored.values()) - RETENTION_MS)
        pipe.pexpire(k, RETENTION_MS)
    pipe.execute()
    return count


def read_velocity(
    client, entity: str, entity_id: str, as_of_ms: int, prefix: str = DEFAULT_PREFIX
) -> dict[str, int]:
    """Features for one card or device as of a moment in event time."""
    other = "devices" if entity == "card" else "cards"
    oldest = as_of_ms - max(WINDOWS_MS.values())
    rows = client.zrangebyscore(
        key(prefix, entity, entity_id), f"({oldest}", as_of_ms, withscores=True
    )
    parsed = []
    for member, score in rows:
        text = member.decode() if isinstance(member, bytes) else member
        _, amount, counterpart = text.split(SEP)
        parsed.append((int(score), int(amount), counterpart))

    features: dict[str, int] = {}
    for name, width in WINDOWS_MS.items():
        inside = [r for r in parsed if r[0] > as_of_ms - width]
        features[f"count_{name}"] = len(inside)
        features[f"amount_minor_{name}"] = sum(r[1] for r in inside)
        features[f"distinct_{other}_{name}"] = len({r[2] for r in inside if r[2]})
    return features
