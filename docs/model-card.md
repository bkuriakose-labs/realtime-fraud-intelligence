# Model card: fraud-scorer, baseline

**These results measure a simulator, not real fraud.** They show that the pipeline works and compare a model with rules on the same data. They do not predict performance on real payments.

## Model

An XGBoost classifier that scores one card payment at a time. Its features cover the payment itself, card and device activity over the last 1, 10 and 60 minutes, and how the payment compares with the card's last 50. All are defined in [streaming/features.py](../streaming/features.py).

## Data

75 simulated days from 5,000 customers: 568,967 payments, 5,477 of them fraudulent (1.0%). That fraud share is deliberately higher than is realistic. The training date is 18 November 2026.

| Set | Payment dates | Payments | Fraudulent |
| --- | --- | --- | --- |
| Train | 27 Sep to 13 Oct | 128,967 | 1,349 |
| Validation | 14 to 18 Oct | 37,836 | 296 |
| Not used: reports may be incomplete | 19 Oct to 17 Nov | | |
| Test | 18 Nov to 3 Dec | 121,693 | 1,098 |

## Results on the test set

The threshold was set on validation data to alert on at most 0.1% of honest payments.

| Metric | Model | Hand-written rules |
| --- | --- | --- |
| Fraudulent payments caught | 97.5% | 62.0% |
| Fraud value caught | 91.8% | 62.7% |
| Alerts that were really fraud | 88.1% | 30.8% |
| Honest payments wrongly flagged | 0.12% (145) | 1.27% (1,527) |
| Caught: card testing (854) | 99.6% | 60.7% |
| Caught: mule ring (151) | 100% | 96.0% |
| Caught: account takeover (93) | 74.2% | 19.4% |

Area under the precision-recall curve for the model: 0.989. The rules alert on 5 or more payments on a card in 10 minutes, 2 or more cards on a device in 60 minutes, or a new device and new country with an amount over 3 times the card's usual. They were written by hand and not tuned.

## Limitations

- **The simulated fraud is too tidy.** There are three fixed patterns, and the test period contains the same three as training. A tiny digital purchase on a new device is already mostly fraud in this data, so 99% of card-testing attacks' first payments are caught. Real attackers vary and adapt.
- **Account takeover is the weak spot**, and the estimate is rough because the test set has only 93 such payments.
- **The false-alert rate drifted** from the 0.1% target to 0.12% on later data.
- **A higher fraud share flatters precision.** At a realistic, lower share, the same model would raise more false alerts for each fraud it catches.
- **Scores are not calibrated probabilities.** Use them for ranking and thresholds only.
- **Merchant country and internet country are inputs.** On real data, they would need a fairness review before use.

## Reproduce

```bash
docker compose up -d --wait
docker compose --profile streaming build
python -m ingestion.generator --sink kafka --customers 5000 --start 2026-09-20 --days 75
docker compose --profile streaming run --rm -e DRAIN=1 spark
python -m ml.train
python -m ml.promote     # serve it through the scoring API
```

Start from empty volumes; other payments in the tables would change the result.

On 2026-12-14 the model was retrained from commit `bd45363` on the same data as `fraud-scorer` v2. Every metric and the threshold matched v1 exactly. Version 2 is the `champion` the scoring API serves.
