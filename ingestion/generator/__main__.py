"""Command-line entry point: ``python -m ingestion.generator --help``."""

from __future__ import annotations

import argparse
import json
import sys
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path

from .simulator import PaymentSimulator, SimConfig

TRANSACTIONS_TOPIC = "payments.transactions.v1"
LABELS_TOPIC = "payments.labels.v1"


def _dumps(record: dict) -> str:
    return json.dumps(record, separators=(",", ":"))


class StdoutSink:
    def transaction(self, key: str, record: dict, at: datetime) -> None:
        sys.stdout.write(_dumps(record) + "\n")

    def label(self, key: str, record: dict, at: datetime) -> None:
        pass  # labels go to files or Kafka only

    def close(self) -> None:
        sys.stdout.flush()


class JsonlSink:
    def __init__(self, out_dir: Path) -> None:
        out_dir.mkdir(parents=True, exist_ok=True)
        self._txns = (out_dir / "transactions.jsonl").open("w", encoding="utf-8")
        self._labels = (out_dir / "labels.jsonl").open("w", encoding="utf-8")

    def transaction(self, key: str, record: dict, at: datetime) -> None:
        self._txns.write(_dumps(record) + "\n")

    def label(self, key: str, record: dict, at: datetime) -> None:
        self._labels.write(_dumps(record) + "\n")

    def close(self) -> None:
        self._txns.close()
        self._labels.close()


class KafkaSink:
    """Keyed by card_id so each card's events stay ordered within one partition.

    The Kafka timestamp is the simulated arrival time, so history generated in minutes still
    shows which payments had arrived when. Training depends on this.
    """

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

    def _send(self, topic: str, key: str, record: dict, at: datetime) -> None:
        value, ms = _dumps(record).encode(), int(at.timestamp() * 1000)
        while True:
            try:
                self._producer.produce(topic, key=key.encode(), value=value, timestamp=ms)
                break
            except BufferError:  # local queue full: let the broker catch up
                self._producer.poll(1)
        self._producer.poll(0)

    def transaction(self, key: str, record: dict, at: datetime) -> None:
        self._send(self._txn_topic, key, record, at)

    def label(self, key: str, record: dict, at: datetime) -> None:
        self._send(self._label_topic, key, record, at)

    def close(self) -> None:
        unsent = self._producer.flush(60)
        if unsent:
            raise SystemExit(f"{unsent} records were not delivered to Kafka")


class GatewaySink:
    """Plays the payment gateway: score each payment with the API, then publish it to Kafka.

    That is the order of a real authorisation: the decision is needed before the payment is
    accepted, and the stream processor learns about the payment afterwards. Duplicates are
    sent to the API again, which answers with the stored decision. If the API cannot answer,
    the payment is still published, as a gateway would fall back to its own rules.
    """

    def __init__(self, api: str, kafka: KafkaSink) -> None:
        try:
            import httpx
        except ImportError as exc:  # pragma: no cover - optional dependency
            raise SystemExit("Gateway sink needs: pip install -r requirements-api.txt") from exc
        self._http = httpx.Client(base_url=api, timeout=5)
        self._kafka = kafka
        self.scored = self.alerts = self.replayed = self.failed = 0

    def transaction(self, key: str, record: dict, at: datetime) -> None:
        try:
            r = self._http.post("/v1/score", json=record)
            r.raise_for_status()
            answer = r.json()
            self.scored += 1
            self.alerts += answer["decision"] == "review"
            self.replayed += bool(answer["replayed"])
        except Exception as exc:
            self.failed += 1
            if self.failed <= 3 or self.failed % 100 == 0:
                print(f"scoring failed ({self.failed}): {exc}", file=sys.stderr)
        self._kafka.transaction(key, record, at)
        if self.scored and self.scored % 500 == 0:
            print(self.summary(), file=sys.stderr)

    def label(self, key: str, record: dict, at: datetime) -> None:
        self._kafka.label(key, record, at)

    def summary(self) -> str:
        return (
            f"scored {self.scored}, sent for review {self.alerts}, "
            f"retries answered from store {self.replayed}, scoring failures {self.failed}"
        )

    def close(self) -> None:
        self._http.close()
        self._kafka.close()
        print(self.summary(), file=sys.stderr)


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description="Generate synthetic payment transactions.")
    length = p.add_mutually_exclusive_group()
    length.add_argument("--count", type=int, default=10_000, help="records to emit (0 = forever)")
    length.add_argument("--days", type=float, help="emit this many simulated days instead")
    p.add_argument(
        "--start",
        type=lambda s: datetime.fromisoformat(s).replace(tzinfo=UTC),
        default=SimConfig.start,
        help="first simulated day, e.g. 2026-09-15 (ignored with --realtime)",
    )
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
    p.add_argument(
        "--sink",
        choices=("stdout", "jsonl", "kafka", "gateway"),
        default="stdout",
        help="gateway: score each payment with the API, then publish it to Kafka",
    )
    p.add_argument("--api", default="http://127.0.0.1:8000", help="scoring API, for --sink gateway")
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
        "start": datetime.now(UTC) if args.realtime else args.start,
    }
    if args.eps:
        config = SimConfig.for_rate(args.eps, **options)
    else:
        config = SimConfig(customers=args.customers, **options)
    if args.sink == "gateway":
        sink = GatewaySink(args.api, KafkaSink(args.bootstrap, args.topic, args.labels_topic))
    elif args.sink == "kafka":
        sink = KafkaSink(args.bootstrap, args.topic, args.labels_topic)
    elif args.sink == "jsonl":
        sink = JsonlSink(args.out)
    else:
        sink = StdoutSink()

    end = config.start + timedelta(days=args.days) if args.days else None
    # Enough to replay this exact run later, for example to recover its fraud labels.
    print(
        f"simulating: seed={config.seed} start={config.start.isoformat()} "
        f"customers={config.customers:,} fraud_scenario_rate={config.fraud_scenario_rate}",
        file=sys.stderr,
    )
    wall_start = time.monotonic()
    emitted = labels = 0
    try:
        for e in PaymentSimulator(config).events():
            if end and e.emitted_at >= end:
                break
            if args.realtime:
                sim_elapsed = (e.emitted_at - config.start).total_seconds() / args.speed
                lag = sim_elapsed - (time.monotonic() - wall_start)
                if lag > 0:
                    time.sleep(lag)
            sink.transaction(e.transaction.card_id, e.transaction.to_record(), e.emitted_at)
            emitted += 1
            if e.label is not None:
                sink.label(e.transaction.card_id, e.label.to_record(), e.emitted_at)
                labels += 1
            if not end and args.count and emitted >= args.count:
                break
    except KeyboardInterrupt:
        pass
    finally:
        sink.close()
    print(f"emitted {emitted} transactions, {labels} fraud labels", file=sys.stderr)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
