"""Fraud metrics that match how alerts are used, not accuracy.

About 99% of payments are honest, so a model that never alerts is 99% accurate. What matters
is how much fraud is caught while disturbing a fixed, small share of honest payments.
"""

from __future__ import annotations

import numpy as np
import pandas as pd


def threshold_for_fpr(scores: np.ndarray, is_fraud: np.ndarray, max_fpr: float) -> float:
    """Lowest threshold that alerts on at most ``max_fpr`` of honest payments.

    A payment is an alert when its score is strictly above the threshold.
    """
    honest = np.sort(scores[is_fraud == 0])[::-1]
    allowed = int(np.floor(max_fpr * len(honest)))
    return float(honest[allowed]) if allowed < len(honest) else float("-inf")


def alert_metrics(alerts: np.ndarray, data: pd.DataFrame) -> dict[str, float]:
    """Metrics for a set of alerts on rows with is_fraud, fraud_pattern and amount_minor."""
    fraud = data["is_fraud"].to_numpy() == 1
    amount = data["amount_minor"].to_numpy(dtype=float)
    caught = alerts & fraud
    out = {
        "recall": caught.sum() / fraud.sum(),
        "precision": caught.sum() / max(1, alerts.sum()),
        "false_positive_rate": (alerts & ~fraud).sum() / (~fraud).sum(),
        "fraud_value_caught": amount[caught].sum() / amount[fraud].sum(),
        "alerts": float(alerts.sum()),
        "false_alerts": float((alerts & ~fraud).sum()),
    }
    patterns = data["fraud_pattern"].to_numpy()
    for pattern in sorted(set(patterns[fraud])):
        mask = patterns == pattern
        out[f"recall_{pattern}"] = (alerts & mask).sum() / mask.sum()
    return {k: float(v) for k, v in out.items()}


def rule_alerts(data: pd.DataFrame) -> np.ndarray:
    """The hand-written rules a model has to beat."""
    velocity = data["card_count_10m"] >= 5
    shared_device = data["device_distinct_cards_60m"] >= 2
    takeover = (
        (data["new_device"] == 1)
        & (data["new_ip_country"] == 1)
        & (data["amount_vs_usual"] > np.log(3))
    )
    return (velocity | shared_device | takeover).to_numpy()
