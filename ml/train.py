"""Train the baseline fraud model: ``python -m ml.train``.

Reads payments and labels from Iceberg, rebuilds point-in-time features, trains as of a past
date, evaluates on the payments that followed, and records the run in MLflow.
"""

from __future__ import annotations

import argparse
import json
import os
import time

os.environ.setdefault("MLFLOW_DISABLE_AGENT_HINT", "1")

import pandas as pd
import xgboost as xgb
from sklearn.metrics import average_precision_score

from ml.evaluate import alert_metrics, rule_alerts, threshold_for_fpr
from processing.training_set import Split, load_tables, point_in_time_features, split_by_time
from streaming.features import FEATURES

PARAMS = {
    "n_estimators": 600,
    "learning_rate": 0.05,
    "max_depth": 5,
    "min_child_weight": 5,
    "subsample": 0.8,
    "colsample_bytree": 0.8,
    "early_stopping_rounds": 40,
    "eval_metric": "aucpr",
    "tree_method": "hist",
    "random_state": 42,
    "n_jobs": 4,
}


def train(split: Split) -> xgb.XGBClassifier:
    cols = list(FEATURES)
    model = xgb.XGBClassifier(**PARAMS)
    model.fit(
        split.train[cols],
        split.train["is_fraud"],
        eval_set=[(split.valid[cols], split.valid["is_fraud"])],
        verbose=False,
    )
    return model


def evaluate(model: xgb.XGBClassifier, split: Split, max_fpr: float) -> tuple[float, dict]:
    """The threshold comes from validation data; every reported number from test data."""
    cols = list(FEATURES)
    valid_scores = model.predict_proba(split.valid[cols])[:, 1]
    threshold = threshold_for_fpr(valid_scores, split.valid["is_fraud"].to_numpy(), max_fpr)
    scores = model.predict_proba(split.test[cols])[:, 1]
    return threshold, {
        "pr_auc": float(average_precision_score(split.test["is_fraud"], scores)),
        "model": alert_metrics(scores > threshold, split.test),
        "rules": alert_metrics(rule_alerts(split.test), split.test),
    }


def log_run(model, split: Split, threshold: float, report: dict, params: dict) -> str:
    import mlflow

    mlflow.set_tracking_uri(os.environ.get("MLFLOW_TRACKING_URI", "sqlite:///mlflow.db"))
    mlflow.set_experiment("fraud-baseline")
    with mlflow.start_run() as run:
        mlflow.log_params({**PARAMS, **params, "best_iteration": model.best_iteration})
        mlflow.log_metric("pr_auc", report["pr_auc"])
        mlflow.log_metric("threshold", threshold)
        for who in ("model", "rules"):
            mlflow.log_metrics({f"{who}_{k}": v for k, v in report[who].items()})
        mlflow.log_dict({"features": list(FEATURES), "threshold": threshold}, "scoring.json")
        mlflow.log_dict(report, "report.json")
        mlflow.xgboost.log_model(
            model,
            name="model",
            input_example=split.train[list(FEATURES)].head(3),
            registered_model_name="fraud-scorer",
        )
        return run.info.run_id


def main() -> None:
    p = argparse.ArgumentParser(description="Train the baseline fraud model.")
    p.add_argument("--as-of", help="training date (default: 15 days before the last payment)")
    p.add_argument("--max-fpr", type=float, default=0.001, help="allowed share of false alerts")
    args = p.parse_args()

    t0 = time.perf_counter()
    payments, labels = load_tables()
    print(f"loaded {len(payments):,} payments, {len(labels):,} labels")
    features = point_in_time_features(payments)
    print(f"features ready after {time.perf_counter() - t0:.0f}s")

    if args.as_of:
        as_of = pd.Timestamp(args.as_of, tz="UTC")
    else:
        as_of = (payments["event_time"].max() - pd.Timedelta(days=15)).floor("D")
    split = split_by_time(features, labels, as_of)
    for name in ("train", "valid", "test"):
        part = getattr(split, name)
        first, last = part["event_time"].min(), part["event_time"].max()
        print(
            f"{name:<6}{first:%Y-%m-%d} to {last:%Y-%m-%d}  {len(part):>8,} payments, "
            f"{part['is_fraud'].sum():>5,} fraud"
        )

    model = train(split)
    threshold, report = evaluate(model, split, args.max_fpr)
    run_id = log_run(
        model, split, threshold, report, {"as_of": str(as_of.date()), "max_fpr": args.max_fpr}
    )
    print(json.dumps({"threshold": threshold, **report}, indent=2))
    gain = pd.Series(model.feature_importances_, index=list(FEATURES))
    print("top features:", gain.sort_values(ascending=False).head(8).round(3).to_dict())
    print(f"MLflow run {run_id}; total {time.perf_counter() - t0:.0f}s")


if __name__ == "__main__":
    main()
