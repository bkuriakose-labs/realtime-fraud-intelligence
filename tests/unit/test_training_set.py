import itertools
import math
from collections import deque

import fakeredis
import numpy as np
import pandas as pd
import pytest

from ingestion.generator import PaymentSimulator, SimConfig
from processing.training_set import (
    DEFAULT_LAG_MS,
    point_in_time_features,
    split_by_time,
    to_payments,
)
from streaming.features import FEATURES, online_features, write_payments


def payments_frame(n: int, **config) -> pd.DataFrame:
    """The Iceberg payments table as the stream processor would have written it."""
    rows = {}
    for e in itertools.islice(PaymentSimulator(SimConfig(**config)).events(), n):
        record = e.transaction.to_record()
        record["kafka_time"] = e.emitted_at
        rows.setdefault(record["transaction_id"], record)
    df = pd.DataFrame(rows.values())
    for c in ("event_time", "kafka_time"):
        df[c] = pd.to_datetime(df[c], utc=True).dt.floor("ms")
    return df


@pytest.fixture(scope="module")
def busy():
    # Busy customers and frequent fraud, so every feature takes many values.
    return payments_frame(
        3_000,
        seed=3,
        customers=300,
        payments_per_customer_per_day=60.0,
        fraud_scenario_rate=0.03,
        late_rate=0.1,
    )


def test_training_features_equal_what_redis_would_have_served(busy):
    offline = point_in_time_features(busy).set_index("transaction_id")[list(FEATURES)]
    ordered = busy.sort_values(["kafka_time", "transaction_id"], ignore_index=True)
    arrivals = (ordered["kafka_time"] - pd.Timestamp(0, tz="UTC")) // pd.Timedelta(milliseconds=1)

    client, waiting = fakeredis.FakeRedis(), deque()
    for arrival, p in zip(arrivals, to_payments(ordered), strict=True):
        while waiting and waiting[0][0] <= arrival - DEFAULT_LAG_MS:
            write_payments(client, [waiting.popleft()[1]])
        online = online_features(client, p)
        want = np.array([online[f] for f in FEATURES], dtype=np.float32)
        got = offline.loc[p.transaction_id].to_numpy(dtype=np.float32)
        np.testing.assert_array_equal(got, want, err_msg=p.transaction_id)
        waiting.append((arrival, p))


def test_features_do_not_change_when_the_future_is_removed(busy):
    """The definition of no leakage: later arrivals cannot affect earlier rows."""
    cutoff = busy["kafka_time"].quantile(0.5)
    full = point_in_time_features(busy).set_index("transaction_id")
    past = point_in_time_features(busy[busy["kafka_time"] <= cutoff]).set_index("transaction_id")
    pd.testing.assert_frame_equal(full.loc[past.index], past)


def make_payment(n: int, event: str, arrival: str, **extra) -> dict:
    return {
        "transaction_id": f"t{n}",
        "event_time": pd.Timestamp(event, tz="UTC"),
        "kafka_time": pd.Timestamp(arrival, tz="UTC"),
        "card_id": "c",
        "device_id": "d",
        "amount_minor": 1000,
        "ip_country": "NL",
        "merchant_country": "NL",
        "merchant_category": "grocery",
        "channel": "ecommerce",
        **extra,
    }


def test_a_late_payment_is_invisible_until_it_arrives():
    df = pd.DataFrame(
        [
            make_payment(1, "2026-01-01 12:00", "2026-01-01 12:08"),  # eight minutes late
            make_payment(2, "2026-01-01 12:05", "2026-01-01 12:05"),
            make_payment(3, "2026-01-01 12:09", "2026-01-01 12:09"),
        ]
    )
    f = point_in_time_features(df).set_index("transaction_id")
    assert f.loc["t2", "card_count_10m"] == 1
    assert f.loc["t3", "card_count_10m"] == 3


def test_takeover_signals_compare_with_the_cards_own_past():
    rows = [make_payment(i, f"2026-01-0{i} 12:00", f"2026-01-0{i} 12:00") for i in range(1, 5)]
    rows.append(
        make_payment(
            9,
            "2026-01-06 12:00",
            "2026-01-06 12:00",
            device_id="new",
            ip_country="AU",
            amount_minor=8000,
        )
    )
    f = point_in_time_features(pd.DataFrame(rows)).set_index("transaction_id")
    first, usual, odd = f.loc["t1"], f.loc["t4"], f.loc["t9"]
    assert math.isnan(first["amount_vs_usual"]) and first["new_device"] == 0
    assert (usual["new_device"], usual["new_ip_country"], usual["amount_vs_usual"]) == (0, 0, 0)
    assert (odd["new_device"], odd["new_ip_country"]) == (1, 1)
    assert odd["amount_vs_usual"] == pytest.approx(math.log(8))


def test_split_uses_only_labels_known_at_training_time():
    days = pd.date_range("2026-01-01", periods=80, freq="D", tz="UTC")
    features = pd.DataFrame({"transaction_id": [f"t{i}" for i in range(80)], "event_time": days})
    as_of = days[60]
    labels = pd.DataFrame(
        {
            "transaction_id": ["t10", "t12", "t40", "t70"],
            "fraud_pattern": "card_testing",
            # t12's report arrives after training; t40 is too recent to be used at all.
            "label_available_at": [days[20], days[61], days[50], days[79]],
        }
    )
    s = split_by_time(features, labels, as_of)
    assert s.train["event_time"].min() == days[7]
    assert s.valid["event_time"].max() < as_of - pd.Timedelta(days=30)
    assert s.test["event_time"].min() == as_of
    assert set(s.train.loc[s.train.is_fraud == 1, "transaction_id"]) == {"t10"}
    assert set(s.test.loc[s.test.is_fraud == 1, "transaction_id"]) == {"t70"}
    used = pd.concat([s.train, s.valid, s.test])["transaction_id"]
    assert "t40" not in set(used) and used.is_unique


def test_split_rejects_too_little_history():
    days = pd.date_range("2026-01-01", periods=35, freq="D", tz="UTC")
    features = pd.DataFrame({"transaction_id": [str(i) for i in range(35)], "event_time": days})
    labels = pd.DataFrame(columns=["transaction_id", "fraud_pattern", "label_available_at"])
    with pytest.raises(ValueError, match="not enough history"):
        split_by_time(features, labels, days[-1])
