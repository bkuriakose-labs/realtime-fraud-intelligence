import numpy as np
import pandas as pd
import pytest

from ml.evaluate import alert_metrics, threshold_for_fpr


def test_threshold_respects_the_false_alert_budget():
    rng = np.random.default_rng(0)
    scores, is_fraud = rng.random(10_000), np.zeros(10_000, dtype=int)
    t = threshold_for_fpr(scores, is_fraud, 0.01)
    assert (scores > t).sum() == 100


def test_threshold_ignores_fraud_scores_and_handles_ties():
    scores = np.array([0.9, 0.5, 0.5, 0.5, 0.1])
    is_fraud = np.array([1, 0, 0, 0, 0])
    t = threshold_for_fpr(scores, is_fraud, 0.25)
    assert ((scores > t) & (is_fraud == 0)).sum() <= 1
    assert scores[0] > t


def test_alert_metrics():
    data = pd.DataFrame(
        {
            "is_fraud": [1, 1, 0, 0, 0],
            "fraud_pattern": ["card_testing", "mule_ring", None, None, None],
            "amount_minor": [100, 900, 50, 50, 50],
        }
    )
    m = alert_metrics(np.array([True, False, True, False, False]), data)
    assert (m["recall"], m["precision"]) == (0.5, 0.5)
    assert m["false_positive_rate"] == pytest.approx(1 / 3)
    assert m["fraud_value_caught"] == pytest.approx(0.1)
    assert (m["recall_card_testing"], m["recall_mule_ring"]) == (1.0, 0.0)
