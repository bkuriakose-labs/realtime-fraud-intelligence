"""Synthetic payment-transaction simulator with labelled fraud patterns.

Deterministic for a given seed. It models what makes stream processing hard, on purpose:

* late arrivals: some records reach the stream minutes after their ``event_time``;
* duplicates: some records are emitted twice (at-least-once delivery upstream);
* hard negatives: legitimate customers travel and buy abroad;
* fraud that only shows up across events: bursts, new devices, shared devices across accounts.
"""

from __future__ import annotations

import bisect
import heapq
import itertools
import math
import random
import uuid
from collections.abc import Iterator
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta

from .model import Emitted, FraudLabel, Transaction

# category -> (median amount in EUR, lognormal sigma, share of card-present payments)
CATEGORIES: dict[str, tuple[float, float, float]] = {
    "grocery": (35.0, 0.6, 0.85),
    "fuel": (55.0, 0.4, 0.95),
    "restaurants": (28.0, 0.7, 0.75),
    "fashion": (70.0, 0.7, 0.40),
    "electronics": (180.0, 0.9, 0.30),
    "travel": (320.0, 0.8, 0.10),
    "digital_goods": (15.0, 1.0, 0.0),
    "gift_cards": (100.0, 0.5, 0.20),
}
LEGIT_CATEGORY_WEIGHTS: dict[str, int] = {
    "grocery": 30,
    "fuel": 10,
    "restaurants": 20,
    "fashion": 12,
    "electronics": 6,
    "travel": 4,
    "digital_goods": 15,
    "gift_cards": 3,
}
COUNTRIES = ("NL", "DE", "SE", "DK", "FI", "NO", "BE", "FR", "ES", "IT", "GB", "AU")
FRAUD_PATTERNS = ("card_testing", "account_takeover", "mule_ring")
FRAUD_PATTERN_WEIGHTS = (5, 3, 2)


@dataclass(frozen=True)
class SimConfig:
    seed: int = 42
    customers: int = 2_000
    merchants_per_market: int = 3
    start: datetime = datetime(2026, 12, 1, tzinfo=UTC)
    events_per_second: float = 50.0
    fraud_scenario_rate: float = 0.002
    travel_rate: float = 0.03
    late_rate: float = 0.02
    max_lateness_s: float = 600.0
    duplicate_rate: float = 0.002
    currency: str = "EUR"


@dataclass
class Customer:
    customer_id: str
    card_id: str
    home_country: str
    devices: list[str]
    spend_scale: float
    activity: float


@dataclass(frozen=True)
class Merchant:
    merchant_id: str
    category: str
    country: str


@dataclass(order=True)
class _Pending:
    emitted_at: datetime
    seq: int
    transaction: Transaction = field(compare=False)
    label: FraudLabel | None = field(compare=False)
    is_duplicate: bool = field(compare=False)


class PaymentSimulator:
    def __init__(self, config: SimConfig | None = None) -> None:
        self.config = config or SimConfig()
        self.rng = random.Random(self.config.seed)
        self._seq = itertools.count()
        self._pending: list[_Pending] = []

        self.customers = [self._new_customer() for _ in range(self.config.customers)]
        self._customer_cum = list(itertools.accumulate(c.activity for c in self.customers))

        self.merchants: list[Merchant] = []
        self._market: dict[tuple[str, str], list[Merchant]] = {}
        for country in COUNTRIES:
            for category in CATEGORIES:
                for _ in range(self.config.merchants_per_market):
                    m = Merchant(self._id("mer"), category, country)
                    self.merchants.append(m)
                    self._market.setdefault((category, country), []).append(m)

        self._categories = list(LEGIT_CATEGORY_WEIGHTS)
        self._category_cum = list(itertools.accumulate(LEGIT_CATEGORY_WEIGHTS.values()))

    # ---------------------------------------------------------------- public API

    def events(self) -> Iterator[Emitted]:
        """Yield records in emission order, forever. ``event_time`` is not monotonic."""
        clock = self.config.start
        while True:
            clock += timedelta(seconds=self.rng.expovariate(self.config.events_per_second))
            while self._pending and self._pending[0].emitted_at <= clock:
                p = heapq.heappop(self._pending)
                yield Emitted(p.emitted_at, p.transaction, p.label, p.is_duplicate)
            if self.rng.random() < self.config.fraud_scenario_rate:
                self._fraud_scenario(clock)
            else:
                self._schedule(self._legit(clock), pattern=None)

    # ---------------------------------------------------------------- helpers

    def _id(self, prefix: str) -> str:
        return f"{prefix}_{self.rng.getrandbits(48):012x}"

    def _uuid(self) -> str:
        return str(uuid.UUID(int=self.rng.getrandbits(128), version=4))

    def _new_customer(self) -> Customer:
        return Customer(
            customer_id=self._id("cus"),
            card_id=self._id("card"),
            home_country=self.rng.choice(COUNTRIES),
            devices=[self._id("dev") for _ in range(self.rng.randint(1, 3))],
            spend_scale=self.rng.lognormvariate(0.0, 0.35),
            activity=self.rng.lognormvariate(0.0, 0.8),
        )

    def _pick_customer(self) -> Customer:
        x = self.rng.random() * self._customer_cum[-1]
        return self.customers[bisect.bisect_right(self._customer_cum, x)]

    def _pick_category(self) -> str:
        x = self.rng.random() * self._category_cum[-1]
        return self._categories[bisect.bisect_right(self._category_cum, x)]

    def _merchant(self, category: str, country: str) -> Merchant:
        return self.rng.choice(self._market[(category, country)])

    def _foreign(self, home: str) -> str:
        return self.rng.choice([c for c in COUNTRIES if c != home])

    def _amount(self, category: str, scale: float, multiplier: float = 1.0) -> int:
        median, sigma, _ = CATEGORIES[category]
        eur = self.rng.lognormvariate(math.log(median * scale * multiplier), sigma)
        return max(1, round(eur * 100))

    def _txn(
        self,
        when: datetime,
        customer: Customer,
        merchant: Merchant,
        amount_minor: int,
        channel: str,
        device_id: str | None,
        ip_country: str | None,
    ) -> Transaction:
        return Transaction(
            transaction_id=self._uuid(),
            event_time=when,
            customer_id=customer.customer_id,
            card_id=customer.card_id,
            merchant_id=merchant.merchant_id,
            merchant_category=merchant.category,
            merchant_country=merchant.country,
            amount_minor=amount_minor,
            currency=self.config.currency,
            channel=channel,
            device_id=device_id,
            ip_country=ip_country,
        )

    def _schedule(self, txn: Transaction, pattern: str | None) -> None:
        cfg = self.config
        emitted_at = txn.event_time
        if self.rng.random() < cfg.late_rate:
            emitted_at += timedelta(seconds=self.rng.uniform(30.0, cfg.max_lateness_s))
        label = None
        if pattern is not None:
            # Chargebacks and fraud reports arrive days to weeks later.
            delay = timedelta(days=self.rng.uniform(1.0, 30.0))
            label = FraudLabel(txn.transaction_id, pattern, txn.event_time + delay)
        heapq.heappush(self._pending, _Pending(emitted_at, next(self._seq), txn, label, False))
        if self.rng.random() < cfg.duplicate_rate:
            again = emitted_at + timedelta(seconds=self.rng.uniform(0.05, 5.0))
            heapq.heappush(self._pending, _Pending(again, next(self._seq), txn, None, True))

    # ---------------------------------------------------------------- legitimate traffic

    def _legit(self, when: datetime) -> Transaction:
        c = self._pick_customer()
        category = self._pick_category()
        abroad = self.rng.random() < self.config.travel_rate
        country = self._foreign(c.home_country) if abroad else c.home_country
        merchant = self._merchant(category, country)
        card_present = self.rng.random() < CATEGORIES[category][2]
        if card_present:
            channel, device, ip = "card_present", None, None
        else:
            channel = self.rng.choice(("ecommerce", "wallet"))
            device = self.rng.choice(c.devices)
            ip = country if abroad and self.rng.random() < 0.5 else c.home_country
        amount = self._amount(category, c.spend_scale)
        return self._txn(when, c, merchant, amount, channel, device, ip)

    # ---------------------------------------------------------------- fraud scenarios

    def _fraud_scenario(self, when: datetime) -> None:
        pattern = self.rng.choices(FRAUD_PATTERNS, weights=FRAUD_PATTERN_WEIGHTS)[0]
        if pattern == "card_testing":
            self._card_testing(when)
        elif pattern == "account_takeover":
            self._account_takeover(when)
        else:
            self._mule_ring(when)

    def _card_testing(self, when: datetime) -> None:
        """A stolen card is probed with tiny payments, then often cashed out."""
        victim = self._pick_customer()
        device, ip = self._id("dev"), self._foreign(victim.home_country)
        for _ in range(self.rng.randint(5, 15)):
            when += timedelta(seconds=self.rng.uniform(5.0, 40.0))
            merchant = self._merchant("digital_goods", self.rng.choice(COUNTRIES))
            amount = self.rng.randint(50, 300)
            txn = self._txn(when, victim, merchant, amount, "ecommerce", device, ip)
            self._schedule(txn, "card_testing")
        if self.rng.random() < 0.6:
            when += timedelta(seconds=self.rng.uniform(60.0, 600.0))
            merchant = self._merchant("electronics", self.rng.choice(COUNTRIES))
            amount = self._amount("electronics", victim.spend_scale, multiplier=4.0)
            txn = self._txn(when, victim, merchant, amount, "ecommerce", device, ip)
            self._schedule(txn, "card_testing")

    def _account_takeover(self, when: datetime) -> None:
        """A new device from abroad makes a few unusually large purchases."""
        victim = self._pick_customer()
        device, ip = self._id("dev"), self._foreign(victim.home_country)
        for _ in range(self.rng.randint(1, 3)):
            when += timedelta(seconds=self.rng.uniform(60.0, 900.0))
            category = self.rng.choice(("electronics", "gift_cards"))
            merchant = self._merchant(category, self.rng.choice(COUNTRIES))
            amount = self._amount(category, victim.spend_scale, multiplier=8.0)
            channel = self.rng.choice(("ecommerce", "wallet"))
            txn = self._txn(when, victim, merchant, amount, channel, device, ip)
            self._schedule(txn, "account_takeover")

    def _mule_ring(self, when: datetime) -> None:
        """Within ten minutes, several accounts on one device buy gift cards at one merchant."""
        ring_device = self._id("dev")
        merchant = self._merchant("gift_cards", self.rng.choice(COUNTRIES))
        for member in self.rng.sample(self.customers, self.rng.randint(3, 6)):
            at = when + timedelta(seconds=self.rng.uniform(0.0, 600.0))
            amount = self.rng.randint(15_000, 50_000)
            txn = self._txn(
                at, member, merchant, amount, "ecommerce", ring_device, merchant.country
            )
            self._schedule(txn, "mule_ring")
