"""Pure business rules of the simulated shop (spec block 2, F3; M10 Q4-Q12). No DB access here."""

from __future__ import annotations

import random
from decimal import ROUND_CEILING, ROUND_FLOOR, ROUND_HALF_UP, Decimal
from typing import Sequence, TypeVar

T = TypeVar("T")

CENT = Decimal("0.01")
MIN_PRICE = CENT

STATUSES = ("NEW", "PAID", "SHIPPED", "DELIVERED", "CANCELLED")
OPEN_STATUSES = ("NEW", "PAID", "SHIPPED")
FINAL_STATUSES = ("DELIVERED", "CANCELLED")

# Lifecycle table: from -> [(to, weight)]. Any transition not listed here is a bug (AC21).
TRANSITIONS: dict[str, tuple[tuple[str, int], ...]] = {
    "NEW": (("PAID", 85), ("CANCELLED", 15)),
    "PAID": (("SHIPPED", 92), ("CANCELLED", 8)),
    "SHIPPED": (("DELIVERED", 100),),
}

# Event weights per tick (decision D7, replaces D4's 35/46/8/8/3). Why: an order needs on average
# 1 + 0.85 x (1 + 0.92) ~ 2.63 status advances to reach a final state, so new orders x 2.63 must stay below the
# advance capacity: 20 x 2.63 ~ 53 < 65 (+ purge fallbacks). With 35/46 the open pool grew by ~10 orders/min.
EVENT_WEIGHTS: tuple[tuple[str, int], ...] = (
    ("new_order", 20),
    ("advance_status", 65),
    ("customer_change", 6),
    ("product_change", 6),
    ("purge", 3),
)

# Status change picks uniformly among the K oldest open orders (by order_ts, order_id), decision D7.
# Why K > 1: with K = 1 the lifecycle would be strictly FIFO and every order would walk NEW -> PAID -> SHIPPED in
# consecutive ticks; a small K keeps some interleaving in the CDC stream while still draining the oldest orders first,
# so the open pool stays bounded instead of aging forever.
OLDEST_OPEN_POOL = 5

PAYMENT_METHODS = ("card", "blik", "paypal", "bank_transfer")
GIFT_PROBABILITY = 0.10
MIN_NEW_QTY, MAX_NEW_QTY = 1, 3
# Price change: +-10 % in steps of 0.01 % so the factor is an exact Decimal (no float in money maths).
MAX_PRICE_CHANGE_BP = 1000  # basis points of 0.01 %, i.e. 1000 = 10.00 %
STOCK_ZERO_PROBABILITY = 0.20
MAX_STOCK = 500


def is_allowed_transition(old: str, new: str) -> bool:
    return any(to == new for to, _ in TRANSITIONS.get(old, ()))


def next_status(current: str, rng: random.Random) -> str:
    """Pick the next status of an open order by the lifecycle probabilities."""
    options = TRANSITIONS.get(current)
    if not options:
        raise ValueError(f"status {current!r} is final or unknown and cannot advance")
    targets = [to for to, _ in options]
    weights = [w for _, w in options]
    return rng.choices(targets, weights=weights, k=1)[0]


def choose_oldest_open(candidates: Sequence[T], rng: random.Random) -> T | None:
    """Pick one of the K oldest open orders. `candidates` must already be sorted oldest first (SQL does that) and
    hold at most OLDEST_OPEN_POOL rows; the choice uses the seeded RNG so SIM_SEED keeps the sequence reproducible."""
    if not candidates:
        return None
    pool = candidates[:OLDEST_OPEN_POOL]
    return pool[rng.randrange(len(pool))]


def pick_event(rng: random.Random) -> str:
    names = [name for name, _ in EVENT_WEIGHTS]
    weights = [w for _, w in EVENT_WEIGHTS]
    return rng.choices(names, weights=weights, k=1)[0]


def total_amount(quantity: int, unit_price: Decimal) -> Decimal:
    """Q6: total = quantity x unit price, exact Decimal rounded to cents."""
    return (Decimal(quantity) * unit_price).quantize(CENT, rounding=ROUND_HALF_UP)


def price_bounds(seed_price: Decimal) -> tuple[Decimal, Decimal]:
    """F3 clamp range [0.5 x seed, 2 x seed], lower bound never below 0.01, both on whole cents inside the range."""
    low = max((seed_price * Decimal("0.5")).quantize(CENT, rounding=ROUND_CEILING), MIN_PRICE)
    high = max((seed_price * 2).quantize(CENT, rounding=ROUND_FLOOR), low)
    return low, high


def changed_price(old_price: Decimal, change_bp: int, seed_price: Decimal) -> Decimal:
    """New list price = old x (1 + change_bp / 10000), rounded to 2 dp and clamped per F3."""
    if abs(change_bp) > MAX_PRICE_CHANGE_BP:
        raise ValueError(f"price change {change_bp} bp is outside +-{MAX_PRICE_CHANGE_BP}")
    factor = Decimal(1) + Decimal(change_bp) / Decimal(10000)
    new_price = (old_price * factor).quantize(CENT, rounding=ROUND_HALF_UP)
    low, high = price_bounds(seed_price)
    return min(max(new_price, low), high)


def random_price_change_bp(rng: random.Random) -> int:
    return rng.randint(-MAX_PRICE_CHANGE_BP, MAX_PRICE_CHANGE_BP)


def new_stock(rng: random.Random) -> tuple[int, bool]:
    """F3 stock rule: 0 with 20 % probability, else uniform 1-500; is_available = stock > 0 (Q11)."""
    stock = 0 if rng.random() < STOCK_ZERO_PROBABILITY else rng.randint(1, MAX_STOCK)
    return stock, stock > 0
