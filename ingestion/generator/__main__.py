"""Command-line entry point: ``python -m ingestion.generator --help``."""

from __future__ import annotations

import argparse
import json
import sys
import time
from datetime import UTC, datetime
from pathlib import Path

from .simulator import PaymentSimulator, SimConfig

TRANSACTIONS_TOPIC = "payments.transactions.v1"
LABELS_TOPIC = "payments.labels.v1"


def _dumps(record: dict) -> str:
    return json.dumps(record, separators=(",", ":"))


class StdoutSink:
    def transaction(self, key: str, record: dict) -> None:
        sys.stdout.write(_dumps(record) + "\n")

    def label(self, key: str, record: dict) -> None:
        pass  # labels go to files or Kafka only

    def close(self) -> None:
        sys.stdout.flush()


class JsonlSink:
    def __init__(self, out_dir: Path) -> None:
        out_dir.mkdir(parents=True, exist_ok=True)
        self._txns = (out_dir / "transactions.jsonl").open("w", encoding="utf-8")
        self._labels = (out_dir / "labels.jsonl").open("w", encoding="utf-8")

    def transaction(self, key: str, record: dict) -> None:
        self._txns.write(_dumps(record) + "\n")

    def label(self, key: str, record: dict) -> None:
        self._labels.write(_dumps(record) + "\n")

    def close(self) -> None:
        self._txns.close()
        self._labels.close()


class KafkaSink:
    """Keyed by card_id so each card's events stay ordered within one partition."""

    def __init__(self, bootstrap: str, txn_topic: str, label_topic: str) -> None:
        try:
            from confluent_kafka import Producer
        except ImportError as exc:  # pragma: no cover - optional dependency
            raise SystemExit("Kafka sink needs: pip install -r requirements-kafka.txt") from exc
        self._producer = Producer(
            {
                "bootstrap.servers": bootstrap,
                "enable.idempotence": True,
                "acks": "all",
                "linger.ms": 20,
                "compression.type": "zstd",
            }
        )
        self._txn_topic, self._label_topic = txn_topic, label_topic

    def _send(self, topic: str, key: str, record: dict) -> None:
        self._producer.produce(topic, key=key.encode(), value=_dumps(record).encode())
        self._producer.poll(0)

    def transaction(self, key: str, record: dict) -> None:
        self._send(self._txn_topic, key, record)

    def label(self, key: str, record: dict) -> None:
        self._send(self._label_topic, key, record)

    def close(self) -> None:
        self._producer.flush(30)


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description="Generate synthetic payment transactions.")
    p.add_argument("--count", type=int, default=10_000, help="records to emit (0 = forever)")
    p.add_argument("--seed", type=int, default=42)
    size = p.add_mutually_exclusive_group()
    size.add_argument("--customers", type=int, default=SimConfig.customers, help="population size")
    size.add_argument(
        "--eps",
        type=float,
        help="simulated payments per second; sets the population so each customer stays realistic",
    )
    p.add_argument(
        "--fraud-rate",
        type=float,
        default=SimConfig.fraud_scenario_rate,
        help="chance that each new event starts a fraud scenario instead",
    )
    p.add_argument("--sink", choices=("stdout", "jsonl", "kafka"), default="stdout")
    p.add_argument("--out", type=Path, default=Path("sample-data/generated"))
    p.add_argument("--bootstrap", default="localhost:9092")
    p.add_argument("--topic", default=TRANSACTIONS_TOPIC)
    p.add_argument("--labels-topic", default=LABELS_TOPIC)
    p.add_argument("--realtime", action="store_true", help="pace output to the wall clock")
    p.add_argument("--speed", type=float, default=1.0, help="with --realtime: time multiplier")
    args = p.parse_args(argv)

    options = {
        "seed": args.seed,
        "fraud_scenario_rate": args.fraud_rate,
        "start": datetime.now(UTC) if args.realtime else SimConfig.start,
    }
    if args.eps:
        config = SimConfig.for_rate(args.eps, **options)
    else:
        config = SimConfig(customers=args.customers, **options)
    if args.sink == "kafka":
        sink = KafkaSink(args.bootstrap, args.topic, args.labels_topic)
    elif args.sink == "jsonl":
        sink = JsonlSink(args.out)
    else:
        sink = StdoutSink()

    wall_start = time.monotonic()
    emitted = labels = 0
    try:
        for e in PaymentSimulator(config).events():
            if args.realtime:
                sim_elapsed = (e.emitted_at - config.start).total_seconds() / args.speed
                lag = sim_elapsed - (time.monotonic() - wall_start)
                if lag > 0:
                    time.sleep(lag)
            sink.transaction(e.transaction.card_id, e.transaction.to_record())
            emitted += 1
            if e.label is not None:
                sink.label(e.transaction.card_id, e.label.to_record())
                labels += 1
            if args.count and emitted >= args.count:
                break
    except KeyboardInterrupt:
        pass
    finally:
        sink.close()
    print(f"emitted {emitted} transactions, {labels} fraud labels", file=sys.stderr)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
