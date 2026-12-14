"""The served model: an XGBoost booster, its feature order and its alert threshold.

Loaded from the MLflow registry by alias (``models:/fraud-scorer@champion``), together with the
``scoring.json`` that training logged beside it, so the threshold always matches the model.
"""

from __future__ import annotations

import os
from dataclasses import dataclass

import numpy as np
import xgboost as xgb

os.environ.setdefault("MLFLOW_DISABLE_AGENT_HINT", "1")

MODEL_NAME = "fraud-scorer"


@dataclass(frozen=True)
class Scorer:
    booster: xgb.Booster
    features: tuple[str, ...]
    threshold: float
    version: str

    def score(self, row: dict[str, float]) -> tuple[float, dict[str, float]]:
        """Fraud score in [0, 1] and each feature's contribution to it, in log-odds."""
        x = np.array([[row[f] for f in self.features]], dtype=np.float32)
        m = xgb.DMatrix(x, feature_names=list(self.features), missing=np.nan)
        score = float(self.booster.predict(m)[0])
        contribs = self.booster.predict(m, pred_contribs=True)[0]  # last column is the bias
        return score, dict(zip(self.features, map(float, contribs[:-1]), strict=True))


def load_scorer(alias: str = "champion", tracking_uri: str | None = None) -> Scorer:
    import mlflow
    from mlflow import MlflowClient

    mlflow.set_tracking_uri(
        tracking_uri or os.environ.get("MLFLOW_TRACKING_URI", "sqlite:///mlflow.db")
    )
    version = MlflowClient().get_model_version_by_alias(MODEL_NAME, alias)
    model = mlflow.xgboost.load_model(f"models:/{MODEL_NAME}@{alias}")
    booster = model.get_booster() if hasattr(model, "get_booster") else model
    spec = mlflow.artifacts.load_dict(f"runs:/{version.run_id}/scoring.json")
    return Scorer(booster, tuple(spec["features"]), float(spec["threshold"]), str(version.version))
