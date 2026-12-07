"""Feature definitions, shared by the stream processor, training and the scoring API.

``feature_vector`` is the single definition of every model feature. Training calls it on
history rebuilt from Iceberg; scoring calls it on history read from Redis.

Redis holds three sorted sets, each scored by event time in milliseconds:

* ``card`` and ``device``: the last 75 minutes of payments, for 1, 10 and 60-minute windows;
* ``profile``: a card's last 50 payments, for "is this unusual for this card?".

A payment is one member, so writing it again changes nothing: duplicates and replays are
harmless, and late payments land at their true position in time. Windows cover
``(as_of - window, as_of]``. No Spark or pandas imports here.
"""

from __future__ import annotations

import math
from collections.abc import Iterable, Sequence
from dataclasses import dataclass

WINDOWS_MS = {"1m": 60_000, "10m": 600_000, "60m": 3_600_000}
RETENTION_MS = WINDOWS_MS["60m"] + 900_000
PROFILE_SIZE = 50
PROFILE_TTL_MS = 90 * 86_400_000
DEFAULT_PREFIX = "feat"
SEP = "|"
CATEGORIES = (
    "grocery",
    "fuel",
    "restaurants",
    "fashion",
    "electronics",
    "travel",
    "digital_goods",
    "gift_cards",
)


@dataclass(frozen=True, slots=True)
class Payment:
    transaction_id: str
    event_ms: int
    card_id: str
    device_id: str | None
    amount_minor: int
    ip_country: str | None = None
    merchant_country: str = ""
    merchant_category: str = ""
    channel: str = ""


# History rows are tuples: (event_ms, transaction_id, amount_minor, counterpart), where the
# counterpart is the device for a card and the card for a device. Profile rows add ip_country.


def window_features(rows: Iterable[Sequence], as_of_ms: int, other: str) -> dict[str, int]:
    """Count, amount and distinct counterparts per window. ``other`` is cards or devices."""
    rows = [r for r in rows if r[0] <= as_of_ms]
    out: dict[str, int] = {}
    for name, width in WINDOWS_MS.items():
        inside = [r for r in rows if r[0] > as_of_ms - width]
        out[f"count_{name}"] = len(inside)
        out[f"amount_minor_{name}"] = sum(r[2] for r in inside)
        out[f"distinct_{other}_{name}"] = len({r[3] for r in inside if r[3]})
    return out


def _with_current(rows: Iterable[Sequence], p: Payment, counterpart: str) -> list[Sequence]:
    """History plus the payment being scored, whether or not it has been stored already."""
    kept = [r for r in rows if r[1] != p.transaction_id]
    kept.append((p.event_ms, p.transaction_id, p.amount_minor, counterpart))
    return kept


def feature_vector(
    p: Payment,
    card_rows: Iterable[Sequence],
    device_rows: Iterable[Sequence],
    profile_rows: Iterable[Sequence],
) -> dict[str, float]:
    """Every model feature for one payment, from whatever history is known."""
    f: dict[str, float] = {"amount_minor": p.amount_minor}

    card = window_features(_with_current(card_rows, p, p.device_id or ""), p.event_ms, "devices")
    f.update({f"card_{k}": v for k, v in card.items()})
    device_history = _with_current(device_rows, p, p.card_id) if p.device_id else []
    device = window_features(device_history, p.event_ms, "cards")
    f.update({f"device_{k}": v for k, v in device.items()})

    past = [r for r in profile_rows if r[1] != p.transaction_id and r[0] <= p.event_ms]
    f["profile_payments"] = len(past)
    if past:
        usual = math.fsum(math.log(r[2]) for r in past) / len(past)
        f["amount_vs_usual"] = math.log(p.amount_minor) - usual
    else:
        f["amount_vs_usual"] = math.nan
    devices = {r[3] for r in past if r[3]}
    countries = {r[4] for r in past if r[4]}
    f["new_device"] = int(bool(p.device_id and devices) and p.device_id not in devices)
    f["new_ip_country"] = int(bool(p.ip_country and countries) and p.ip_country not in countries)

    f["ip_merchant_mismatch"] = int(bool(p.ip_country) and p.ip_country != p.merchant_country)
    f["is_card_present"] = int(p.channel == "card_present")
    f["is_wallet"] = int(p.channel == "wallet")
    for category in CATEGORIES:
        f[f"category_{category}"] = int(p.merchant_category == category)
    return f


FEATURES = tuple(feature_vector(Payment("", 0, "", None, 1), [], [], []))


# ---------------------------------------------------------------- Redis


def key(prefix: str, kind: str, entity_id: str) -> str:
    return f"{prefix}:{kind}:{entity_id}"


def write_payments(client, payments: Iterable[Payment], prefix: str = DEFAULT_PREFIX) -> int:
    """Add payments to their card, device and profile histories. Returns how many."""
    recent: dict[str, dict[str, int]] = {}
    profiles: dict[str, dict[str, int]] = {}
    count = 0
    for p in payments:
        count += 1
        head, device = f"{p.transaction_id}{SEP}{p.amount_minor}{SEP}", p.device_id or ""
        recent.setdefault(key(prefix, "card", p.card_id), {})[head + device] = p.event_ms
        if p.device_id:
            recent.setdefault(key(prefix, "device", device), {})[head + p.card_id] = p.event_ms
        member = f"{head}{device}{SEP}{p.ip_country or ''}"
        profiles.setdefault(key(prefix, "profile", p.card_id), {})[member] = p.event_ms
    if not count:
        return 0
    pipe = client.pipeline(transaction=False)
    for k, scored in recent.items():
        pipe.zadd(k, scored)
        pipe.zremrangebyscore(k, "-inf", max(scored.values()) - RETENTION_MS)
        pipe.pexpire(k, RETENTION_MS)
    for k, scored in profiles.items():
        pipe.zadd(k, scored)
        pipe.zremrangebyrank(k, 0, -(PROFILE_SIZE + 1))
        pipe.pexpire(k, PROFILE_TTL_MS)
    pipe.execute()
    return count


def _parse(rows) -> list[tuple]:
    parsed = []
    for member, score in rows:
        text = member.decode() if isinstance(member, bytes) else member
        txn, amount, *rest = text.split(SEP)
        parsed.append((int(score), txn, int(amount), *rest))
    return parsed


def read_velocity(
    client, entity: str, entity_id: str, as_of_ms: int, prefix: str = DEFAULT_PREFIX
) -> dict[str, int]:
    """Window features for one card or device as of a moment in event time."""
    oldest = as_of_ms - max(WINDOWS_MS.values())
    k = key(prefix, entity, entity_id)
    rows = _parse(client.zrangebyscore(k, f"({oldest}", as_of_ms, withscores=True))
    return window_features(rows, as_of_ms, "devices" if entity == "card" else "cards")


def online_features(client, p: Payment, prefix: str = DEFAULT_PREFIX) -> dict[str, float]:
    """Every model feature for one payment, from Redis, in one round trip."""
    oldest = f"({p.event_ms - max(WINDOWS_MS.values())}"
    pipe = client.pipeline(transaction=False)
    card_key = key(prefix, "card", p.card_id)
    device_key = key(prefix, "device", p.device_id or "")
    pipe.zrangebyscore(card_key, oldest, p.event_ms, withscores=True)
    pipe.zrangebyscore(device_key, oldest, p.event_ms, withscores=True)
    pipe.zrange(key(prefix, "profile", p.card_id), 0, -1, withscores=True)
    return feature_vector(p, *map(_parse, pipe.execute()))
