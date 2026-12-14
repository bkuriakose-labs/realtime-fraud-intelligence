"""Reason codes: which features pushed a payment's score up, in words an analyst can act on.

The scorer gives each feature's contribution to the score in log-odds (XGBoost's SHAP values).
Only features that raised the risk become reasons. Related features share a code, so "many
payments on this card" appears once even when the 1, 10 and 60-minute counts all contributed.

A reason describes the value the model actually saw. A card with no history has no usual
amount, so the model's reaction to that missing value reads "No payment history on this card",
never "Amount is unusual".
"""

from __future__ import annotations

import math
from collections.abc import Mapping
from dataclasses import dataclass

WINDOW_WORDS = {"1m": "1 minute", "10m": "10 minutes", "60m": "60 minutes"}

# feature prefix -> (code, description); "{w}" becomes the time window.
_WINDOWED = {
    "card_count_": ("CARD_VELOCITY", "Many payments on this card in the last {w}"),
    "card_amount_minor_": ("CARD_SPEND", "High spend on this card in the last {w}"),
    "card_distinct_devices_": (
        "CARD_MANY_DEVICES",
        "Card used from several devices in the last {w}",
    ),
    "device_count_": ("DEVICE_VELOCITY", "Many payments from this device in the last {w}"),
    "device_amount_minor_": ("DEVICE_SPEND", "High spend from this device in the last {w}"),
    "device_distinct_cards_": (
        "DEVICE_MANY_CARDS",
        "Several cards used on this device in the last {w}",
    ),
}
_SINGLE = {
    "amount_minor": ("AMOUNT", "Payment amount"),
    "amount_vs_usual": ("AMOUNT_UNUSUAL", "Amount is unusual for this card"),
    "profile_payments": ("THIN_HISTORY", "Little payment history on this card"),
    "new_device": ("NEW_DEVICE", "Device not seen before on this card"),
    "new_ip_country": ("NEW_COUNTRY", "Internet country not seen before on this card"),
    "ip_merchant_mismatch": ("COUNTRY_MISMATCH", "Internet country differs from merchant country"),
    "is_card_present": ("CHANNEL", "Payment channel"),
    "is_wallet": ("CHANNEL", "Payment channel"),
}


@dataclass(frozen=True, slots=True)
class Reason:
    code: str
    description: str
    feature: str
    impact: float  # log-odds added to the score by this feature

    def as_dict(self) -> dict:
        return {
            "code": self.code,
            "description": self.description,
            "feature": self.feature,
            "impact": round(self.impact, 4),
        }


NO_HISTORY = ("THIN_HISTORY", "No payment history on this card")


def _missing(value: float | None) -> bool:
    return value is None or (isinstance(value, float) and math.isnan(value))


def describe(feature: str, value: float | None = 0.0) -> tuple[str, str]:
    """The reason code and description for one model feature, given the value it had."""
    if feature == "amount_vs_usual" and _missing(value):
        return NO_HISTORY
    if feature == "profile_payments" and value == 0:
        return NO_HISTORY
    if feature in _SINGLE:
        return _SINGLE[feature]
    if feature.startswith("category_"):
        category = feature.removeprefix("category_").replace("_", " ")
        return "MERCHANT_CATEGORY", f"Merchant category: {category}"
    for prefix, (code, text) in _WINDOWED.items():
        if feature.startswith(prefix):
            window = feature.removeprefix(prefix)
            return code, text.format(w=WINDOW_WORDS[window])
    raise KeyError(f"no reason code for feature {feature!r}")


def top_reasons(
    contributions: dict[str, float],
    features: Mapping[str, float | None] | None = None,
    limit: int = 3,
    floor: float = 0.05,
) -> list[Reason]:
    """The features that raised the risk most, one per reason code, largest first.

    ``features`` holds the values that were scored, so a missing value is described as
    missing. Contributions below ``floor`` log-odds are noise, not reasons.
    """
    values = features or {}
    best: dict[str, Reason] = {}
    for feature, impact in contributions.items():
        if impact < floor:
            continue
        code, text = describe(feature, values.get(feature, 0.0))
        if code not in best or impact > best[code].impact:
            best[code] = Reason(code, text, feature, impact)
    return sorted(best.values(), key=lambda r: r.impact, reverse=True)[:limit]
