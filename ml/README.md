# ml

| File | Purpose |
| --- | --- |
| `train.py` | Trains the XGBoost baseline, evaluates it on later payments, and records the run in MLflow |
| `evaluate.py` | Alert threshold, fraud metrics, and the hand-written rules used for comparison |
| `promote.py` | Gives a trained version the `champion` alias, which makes the scoring API serve it |

Results and limitations: [model card](../docs/model-card.md).

```bash
pip install -r requirements-ml.txt -r requirements-streaming.txt
python -m ml.train
python -m ml.promote                                 # newest version becomes 'champion'
mlflow ui --backend-store-uri sqlite:///mlflow.db     # http://localhost:5000
```
