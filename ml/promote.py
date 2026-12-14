"""Make a trained model version the one the scoring API serves: ``python -m ml.promote``.

Training registers every run as a new version of ``fraud-scorer``; nothing goes live until a
version is given the ``champion`` alias here. With no ``--version``, the newest one is promoted.
"""

from __future__ import annotations

import argparse
import os

os.environ.setdefault("MLFLOW_DISABLE_AGENT_HINT", "1")

MODEL_NAME = "fraud-scorer"
ALIAS = "champion"


def main() -> None:
    p = argparse.ArgumentParser(description="Give a fraud-scorer version the champion alias.")
    p.add_argument("--version", help="model version to promote (default: the newest)")
    args = p.parse_args()

    import mlflow
    from mlflow import MlflowClient

    mlflow.set_tracking_uri(os.environ.get("MLFLOW_TRACKING_URI", "sqlite:///mlflow.db"))
    client = MlflowClient()
    versions = client.search_model_versions(f"name = '{MODEL_NAME}'")
    if not versions:
        raise SystemExit(f"no versions of {MODEL_NAME}; run python -m ml.train first")
    version = args.version or str(max(int(v.version) for v in versions))
    chosen = client.get_model_version(MODEL_NAME, version)
    run = client.get_run(chosen.run_id)
    client.set_registered_model_alias(MODEL_NAME, ALIAS, version)
    commit = run.data.tags.get("mlflow.source.git.commit", "unknown")[:7]
    print(
        f"{MODEL_NAME} v{version} is now '{ALIAS}' "
        f"(run {chosen.run_id[:8]}, commit {commit}, "
        f"threshold {run.data.metrics.get('threshold', float('nan')):.4f})"
    )


if __name__ == "__main__":
    main()
