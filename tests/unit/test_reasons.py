import math

import pytest

from api.reasons import describe, top_reasons
from streaming.features import FEATURES


@pytest.mark.parametrize("feature", FEATURES)
def test_every_model_feature_has_a_reason_code(feature):
    """Adding a feature without a plain-language reason should fail here, not in production."""
    code, text = describe(feature)
    assert code.isupper()
    assert "{" not in text


def test_reasons_are_ranked_and_one_per_code():
    reasons = top_reasons(
        {
            "card_count_1m": 0.4,
            "card_count_10m": 0.9,  # same code as above: only the stronger one is kept
            "new_device": 0.6,
            "amount_minor": 0.3,
            "is_card_present": -1.2,  # lowered the risk: never a reason
        }
    )
    assert [(r.code, r.feature) for r in reasons] == [
        ("CARD_VELOCITY", "card_count_10m"),
        ("NEW_DEVICE", "new_device"),
        ("AMOUNT", "amount_minor"),
    ]
    assert reasons[0].description == "Many payments on this card in the last 10 minutes"


def test_tiny_contributions_are_not_reasons():
    assert top_reasons({"new_device": 0.01, "amount_minor": -0.5}) == []


def test_limit():
    contributions = {
        "new_device": 0.5,
        "new_ip_country": 0.4,
        "amount_minor": 0.3,
        "is_wallet": 0.2,
    }
    assert len(top_reasons(contributions, limit=2)) == 2


@pytest.mark.parametrize("missing", [math.nan, None])
def test_missing_usual_amount_is_described_as_no_history(missing):
    """A card with no history has no usual amount: the reason must not claim one."""
    reasons = top_reasons(
        {"amount_vs_usual": 2.9, "profile_payments": 0.4},
        {"amount_vs_usual": missing, "profile_payments": 0},
    )
    assert [(r.code, r.description, r.feature) for r in reasons] == [
        ("THIN_HISTORY", "No payment history on this card", "amount_vs_usual"),
    ]


def test_unusual_amount_with_history_keeps_its_reason():
    reasons = top_reasons(
        {"amount_vs_usual": 2.1, "profile_payments": 0.2},
        {"amount_vs_usual": 2.3, "profile_payments": 2},
    )
    assert [(r.code, r.description) for r in reasons] == [
        ("AMOUNT_UNUSUAL", "Amount is unusual for this card"),
        ("THIN_HISTORY", "Little payment history on this card"),
    ]


def test_category_reason_names_the_category():
    assert describe("category_gift_cards") == ("MERCHANT_CATEGORY", "Merchant category: gift cards")
