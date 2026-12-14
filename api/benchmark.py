"""Latency and throughput of a running scoring API: ``python -m api.benchmark``.

Seeds Redis with history for a few cards and devices (as the stream processor would), then
scores fresh payments for them, first one at a time and then from several clients at once.
Every payment gets a new transaction id, so each request does the full work: Redis read,
features, model, reasons and a Postgres insert.

It reports what it measured on the machine it ran on; nothing here extrapolates.
"""

from __future__ import annotations

import argparse
import os
import platform
import statistics
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime

import httpx
import redis

from streaming.features import DEFAULT_PREFIX, Payment, write_payments

DAY_MS = 86_400_000


def _id(prefix: str) -> str:
    return f"{prefix}_{uuid.uuid4().hex[:12]}"


def seed(client: redis.Redis, cards: int, prefix: str) -> list[tuple[str, str]]:
    """Give each card 30 days of history on its own device, plus a few payments this hour."""
    now = int(time.time() * 1000)
    pairs, payments = [], []
    for _ in range(cards):
        card, device = _id("card"), _id("dev")
        pairs.append((card, device))
        payments += [
            Payment(str(uuid.uuid4()), now - d * DAY_MS, card, device, 2000 + d * 37, "NL")
            for d in range(1, 31)
        ]
        payments += [
            Payment(str(uuid.uuid4()), now - m * 60_000, card, device, 1500, "NL")
            for m in (3, 12, 40)
        ]
    write_payments(client, payments, prefix)
    return pairs


def body(card: str, device: str) -> dict:
    return {
        "transaction_id": f"bench-{uuid.uuid4()}",
        "event_time": datetime.now(UTC).isoformat(),
        "customer_id": _id("cus"),
        "card_id": card,
        "merchant_id": _id("mer"),
        "merchant_category": "restaurants",
        "merchant_country": "NL",
        "amount_minor": 2750,
        "currency": "EUR",
        "channel": "ecommerce",
        "device_id": device,
        "ip_country": "NL",
    }


def pct(values: list[float], p: float) -> float:
    ordered = sorted(values)
    return ordered[min(len(ordered) - 1, int(round(p / 100 * (len(ordered) - 1))))]


def run(api: str, pairs, n: int, workers: int) -> dict:
    server, rtt = [], []

    def one(i: int) -> None:
        card, device = pairs[i % len(pairs)]
        t = time.perf_counter()
        r = clients[i % workers].post(f"{api}/v1/score", json=body(card, device))
        rtt.append((time.perf_counter() - t) * 1000)
        r.raise_for_status()
        server.append(r.json()["latency_ms"])

    clients = [httpx.Client(timeout=10) for _ in range(workers)]
    try:
        for i in range(min(20, n)):  # warm-up: connections, caches; not counted
            clients[0].post(f"{api}/v1/score", json=body(*pairs[i % len(pairs)]))
        started = time.perf_counter()
        with ThreadPoolExecutor(workers) as pool:
            list(pool.map(one, range(n)))
        elapsed = time.perf_counter() - started
    finally:
        for c in clients:
            c.close()
    return {
        "workers": workers,
        "requests": n,
        "per_second": n / elapsed,
        "server_p50": pct(server, 50),
        "server_p99": pct(server, 99),
        "rtt_p50": pct(rtt, 50),
        "rtt_p95": pct(rtt, 95),
        "rtt_p99": pct(rtt, 99),
        "rtt_mean": statistics.fmean(rtt),
    }


def main() -> None:
    p = argparse.ArgumentParser(description="Benchmark a running scoring API.")
    p.add_argument("--api", default=os.environ.get("API_URL", "http://127.0.0.1:8000"))
    p.add_argument("--redis", default=os.environ.get("REDIS_URL", "redis://127.0.0.1:6379/0"))
    p.add_argument("--requests", type=int, default=1000)
    p.add_argument("--workers", type=int, nargs="+", default=[1, 4, 8])
    p.add_argument("--cards", type=int, default=50)
    args = p.parse_args()

    pairs = seed(redis.Redis.from_url(args.redis), args.cards, DEFAULT_PREFIX)
    print(f"machine: {platform.platform()}, {os.cpu_count()} logical CPUs, Python "
          f"{platform.python_version()}; API at {args.api}")  # fmt: skip
    print(f"{'clients':>7} {'req/s':>7} {'server p50':>11} {'server p99':>11} "
          f"{'trip p50':>9} {'trip p95':>9} {'trip p99':>9}   (ms)")  # fmt: skip
    for w in args.workers:
        r = run(args.api, pairs, args.requests, w)
        print(
            f"{r['workers']:>7} {r['per_second']:>7.0f} {r['server_p50']:>11.1f} "
            f"{r['server_p99']:>11.1f} {r['rtt_p50']:>9.1f} {r['rtt_p95']:>9.1f} "
            f"{r['rtt_p99']:>9.1f}"
        )


if __name__ == "__main__":
    main()
