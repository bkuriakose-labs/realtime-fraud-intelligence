"""Synthetic payment-transaction simulator with labelled fraud patterns.

Deterministic for a given seed. It models what makes stream processing hard, on purpose:

* late arrivals: some records reach the stream minutes after their ``event_time``;
* duplicates: some records are emitted twice (at-least-once delivery upstream);
* realistic pace: a customer pays about 1.5 times a day, so a burst stands out;
* hard negatives: legitimate customers travel, visit several shops in a row, and make
  quick in-app purchases that resemble card testing;
* fraud that only shows up across events: bursts, new devices, shared devices across accounts.
"""

from __future__ import annotations

import bisect
import hashlib
import heapq
import itertools
import math
import random
import uuid
from array import array
from collections.abc import Iterator
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from functools import lru_cache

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
SECONDS_PER_DAY = 86_400
# Extra payments that follow the first one, as inclusive (min, max).
TRIP_EXTRA = (1, 4)
APP_BURST_EXTRA = (2, 7)


@dataclass(frozen=True)
class SimConfig:
    seed: int = 42
    customers: int = 20_000
    payments_per_customer_per_day: float = 1.5
    merchants_per_market: int = 3
    start: datetime = datetime(2026, 12, 1, tzinfo=UTC)
    fraud_scenario_rate: float = 0.002
    travel_rate: float = 0.03
    shopping_trip_rate: float = 0.12
    app_burst_rate: float = 0.01
    # Honest online behaviour that looks suspicious on its own.
    foreign_shop_rate: float = 0.20  # buying from a website in another country
    vpn_rate: float = 0.03  # internet address appears to be in another country
    unseen_device_rate: float = 0.03  # new phone, cleared cookies, someone else's laptop
    shared_device_rate: float = 0.15  # second person of a household uses the first one's device
    # Fraudsters who cover their tracks.
    local_proxy_rate: float = 0.50  # internet address in the victim's own country
    local_shop_rate: float = 0.50  # shop in the victim's own country
    hijacked_device_rate: float = 0.25  # takeover through the victim's own device
    late_rate: float = 0.02
    max_lateness_s: float = 600.0
    duplicate_rate: float = 0.002
    currency: str = "EUR"

    @classmethod
    def for_rate(cls, events_per_second: float, **overrides) -> SimConfig:
        """Size the population so the stream runs at this rate and customers stay realistic."""
        per_day = overrides.get("payments_per_customer_per_day", cls.payments_per_customer_per_day)
        customers = max(10, round(events_per_second * SECONDS_PER_DAY / per_day))
        return cls(customers=customers, **overrides)

    @property
    def events_per_second(self) -> float:
        return self.customers * self.payments_per_customer_per_day / SECONDS_PER_DAY


@dataclass
class Customer:
    customer_id: str
    card_id: str
    home_country: str
    devices: list[str]
    spend_scale: float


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
        # Transaction ids are unique to the whole configuration, not just the seed. Two runs
        # with the same seed but a different start or population are different payments and
        # must not share ids: the lakehouse would keep the first and silently drop the other.
        # Rerunning the exact same configuration still gives the same ids, so a reload stays
        # idempotent. XOR keeps the random stream, and so every other value, unchanged.
        digest = hashlib.sha256(repr(self.config).encode()).digest()
        self._id_salt = int.from_bytes(digest[:16], "big")
        self._seq = itertools.count()
        self._pending: list[_Pending] = []

        # Only the activity weights are held in memory (8 bytes each). Customers are derived
        # from their index on demand, so a population of a million costs about 8 MB.
        self._customer_cum = array("d")
        total = 0.0
        for _ in range(self.config.customers):
            total += self.rng.lognormvariate(0.0, 0.8)
            self._customer_cum.append(total)
        self._customer = lru_cache(maxsize=20_000)(self._derive_customer)

        # One arrival can bring several payments, so arrivals are rarer than payments.
        per_arrival = (
            1
            + self.config.shopping_trip_rate * sum(TRIP_EXTRA) / 2
            + self.config.app_burst_rate * sum(APP_BURST_EXTRA) / 2
        )
        self._arrivals_per_second = self.config.events_per_second / per_arrival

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
            clock += timedelta(seconds=self.rng.expovariate(self._arrivals_per_second))
            while self._pending and self._pending[0].emitted_at <= clock:
                p = heapq.heappop(self._pending)
                yield Emitted(p.emitted_at, p.transaction, p.label, p.is_duplicate)
            if self.rng.random() < self.config.fraud_scenario_rate:
                self._fraud_scenario(clock)
            else:
                self._legit_arrival(clock)

    # ---------------------------------------------------------------- helpers

    def _id(self, prefix: str) -> str:
        return f"{prefix}_{self.rng.getrandbits(48):012x}"

    def _uuid(self) -> str:
        return str(uuid.UUID(int=self.rng.getrandbits(128) ^ self._id_salt, version=4))

    def _derive_customer(self, index: int) -> Customer:
        """The same seed and index always give the same customer."""
        rng = random.Random(f"{self.config.seed}:{index}")
        shares = index % 2 == 1 and rng.random() < self.config.shared_device_rate
        shared = self._customer(index - 1).devices[:1] if shares else []
        return Customer(
            customer_id=f"cus_{rng.getrandbits(48):012x}",
            card_id=f"card_{rng.getrandbits(48):012x}",
            home_country=rng.choice(COUNTRIES),
            devices=shared + [f"dev_{rng.getrandbits(48):012x}" for _ in range(rng.randint(1, 3))],
            spend_scale=rng.lognormvariate(0.0, 0.35),
        )

    def _pick_customer(self) -> Customer:
        x = self.rng.random() * self._customer_cum[-1]
        return self._customer(bisect.bisect_right(self._customer_cum, x))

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

    def _legit_arrival(self, when: datetime) -> None:
        """One payment, sometimes the start of a shopping trip or an in-app burst."""
        c = self._pick_customer()
        cfg, roll = self.config, self.rng.random()
        if roll < cfg.app_burst_rate:
            self._app_burst(c, when)
            return
        self._schedule(self._legit(c, when), pattern=None)
        if roll < cfg.app_burst_rate + cfg.shopping_trip_rate:
            for _ in range(self.rng.randint(*TRIP_EXTRA)):
                when += timedelta(seconds=self.rng.uniform(120.0, 1200.0))
                self._schedule(self._legit(c, when), pattern=None)

    def _app_burst(self, c: Customer, when: datetime) -> None:
        """Quick small purchases in one app, on the customer's own device."""
        merchant = self._merchant("digital_goods", c.home_country)
        device = self.rng.choice(c.devices)
        for _ in range(1 + self.rng.randint(*APP_BURST_EXTRA)):
            amount = self.rng.randint(99, 999)
            txn = self._txn(when, c, merchant, amount, "ecommerce", device, c.home_country)
            self._schedule(txn, pattern=None)
            when += timedelta(seconds=self.rng.uniform(15.0, 120.0))

    def _legit(self, c: Customer, when: datetime) -> Transaction:
        category = self._pick_category()
        abroad = self.rng.random() < self.config.travel_rate
        country = self._foreign(c.home_country) if abroad else c.home_country
        card_present = self.rng.random() < CATEGORIES[category][2]
        if not card_present and self.rng.random() < self.config.foreign_shop_rate:
            merchant = self._merchant(category, self._foreign(c.home_country))
        else:
            merchant = self._merchant(category, country)
        if card_present:
            channel, device, ip = "card_present", None, None
        else:
            channel = self.rng.choice(("ecommerce", "wallet"))
            unseen = self.rng.random() < self.config.unseen_device_rate
            device = self._id("dev") if unseen else self.rng.choice(c.devices)
            ip = country if abroad and self.rng.random() < 0.5 else c.home_country
            if self.rng.random() < self.config.vpn_rate:
                ip = self._foreign(c.home_country)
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

    def _fraud_ip(self, victim: Customer) -> str:
        if self.rng.random() < self.config.local_proxy_rate:
            return victim.home_country
        return self._foreign(victim.home_country)

    def _fraud_merchant(self, category: str, victim: Customer) -> Merchant:
        local = self.rng.random() < self.config.local_shop_rate
        return self._merchant(
            category, victim.home_country if local else self.rng.choice(COUNTRIES)
        )

    def _card_testing(self, when: datetime) -> None:
        """A stolen card is probed with tiny payments, then often cashed out."""
        victim = self._pick_customer()
        device, ip = self._id("dev"), self._fraud_ip(victim)
        for _ in range(self.rng.randint(5, 15)):
            when += timedelta(seconds=self.rng.uniform(5.0, 40.0))
            merchant = self._fraud_merchant("digital_goods", victim)
            amount = self.rng.randint(50, 300)
            txn = self._txn(when, victim, merchant, amount, "ecommerce", device, ip)
            self._schedule(txn, "card_testing")
        if self.rng.random() < 0.6:
            when += timedelta(seconds=self.rng.uniform(60.0, 600.0))
            merchant = self._fraud_merchant("electronics", victim)
            amount = self._amount("electronics", victim.spend_scale, multiplier=4.0)
            txn = self._txn(when, victim, merchant, amount, "ecommerce", device, ip)
            self._schedule(txn, "card_testing")

    def _account_takeover(self, when: datetime) -> None:
        """Someone else makes a few larger purchases, sometimes from the victim's own device."""
        victim = self._pick_customer()
        hijacked = self.rng.random() < self.config.hijacked_device_rate
        device = self.rng.choice(victim.devices) if hijacked else self._id("dev")
        ip = victim.home_country if hijacked else self._fraud_ip(victim)
        for _ in range(self.rng.randint(1, 3)):
            when += timedelta(seconds=self.rng.uniform(60.0, 900.0))
            category = self.rng.choice(("electronics", "gift_cards"))
            merchant = self._fraud_merchant(category, victim)
            multiplier = self.rng.uniform(2.0, 8.0)
            amount = self._amount(category, victim.spend_scale, multiplier)
            channel = self.rng.choice(("ecommerce", "wallet"))
            txn = self._txn(when, victim, merchant, amount, channel, device, ip)
            self._schedule(txn, "account_takeover")

    def _mule_ring(self, when: datetime) -> None:
        """Within ten minutes, several accounts on one device buy gift cards at one merchant."""
        ring_device = self._id("dev")
        merchant = self._merchant("gift_cards", self.rng.choice(COUNTRIES))
        members = self.rng.sample(range(self.config.customers), self.rng.randint(3, 6))
        for member in map(self._customer, members):
            at = when + timedelta(seconds=self.rng.uniform(0.0, 600.0))
            amount = self.rng.randint(15_000, 50_000)
            txn = self._txn(
                at, member, merchant, amount, "ecommerce", ring_device, merchant.country
            )
            self._schedule(txn, "mule_ring")
