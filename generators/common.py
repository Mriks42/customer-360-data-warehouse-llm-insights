"""Shared building blocks for every generator.

Four ideas live here, and every generator relies on them:

1. Per-entity randomness (`rng`, `uniform`, `stable_uuid`). Each random draw is seeded by
   (global seed, namespace, entity key), never by one global stream. A customer's data
   therefore doesn't depend on iteration order, worker count, or which other customers are
   in the run.
2. One email rule (`canonical_email`, `email_sha256`). Every source that hashes emails uses
   these two functions; dbt applies the same rule later.
3. Time zones. Olist timestamps are São Paulo local time with no offset. Generated sources
   emit UTC, like real SaaS APIs and logs, so conversions go through `local_to_utc`.
4. One Olist reader (`load_olist`), so every generator sees the same parsed data.
"""

from __future__ import annotations

import csv
import hashlib
import math
import random
import uuid
from collections import defaultdict
from collections.abc import Iterable, Iterator, Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from zoneinfo import ZoneInfo

SAO_PAULO = ZoneInfo("America/Sao_Paulo")
EPOCH = datetime(1970, 1, 1, tzinfo=UTC)

# --------------------------------------------------------------------------------------
# Deterministic randomness
# --------------------------------------------------------------------------------------


def _key(seed: int, namespace: str, key: object) -> str:
    return f"{seed}|{namespace}|{key}"


def rng(seed: int, namespace: str, key: object) -> random.Random:
    """A random generator dedicated to one entity and one purpose.

    `random.Random` seeds string inputs through SHA-512, so the stream is identical across
    runs and machines (unlike Python's salted `hash()`). Namespacing by purpose means that
    changing, say, device logic never shifts the names drawn for the same customer.
    """
    return random.Random(_key(seed, namespace, key))


def uniform(seed: int, namespace: str, key: object) -> float:
    """One deterministic draw in [0, 1). Much cheaper than building an `rng` when a single
    yes/no decision is needed for millions of (entity, campaign) pairs."""
    digest = hashlib.blake2b(_key(seed, namespace, key).encode(), digest_size=8).digest()
    return int.from_bytes(digest, "big") / 2**64


def stable_uuid(seed: int, namespace: str, key: object) -> str:
    """A UUID (version-4 layout) derived from a key, so IDs are reproducible."""
    raw = bytearray(hashlib.blake2b(_key(seed, namespace, key).encode(), digest_size=16).digest())
    raw[6] = (raw[6] & 0x0F) | 0x40
    raw[8] = (raw[8] & 0x3F) | 0x80
    return str(uuid.UUID(bytes=bytes(raw)))


def weighted_choice(r: random.Random, pairs: Sequence[tuple[str, float]]) -> str:
    return r.choices([p[0] for p in pairs], weights=[p[1] for p in pairs])[0]


def poisson(r: random.Random, lam: float) -> int:
    """Poisson draw (the standard library has none). Knuth's method for small means,
    a rounded normal approximation for large ones."""
    if lam <= 0:
        return 0
    if lam > 30:
        return max(0, round(r.gauss(lam, math.sqrt(lam))))
    limit, k, p = math.exp(-lam), 0, 1.0
    while True:
        p *= r.random()
        if p <= limit:
            return k
        k += 1


# --------------------------------------------------------------------------------------
# Email identity
# --------------------------------------------------------------------------------------


def canonical_email(email: str) -> str:
    """The single normalization rule: trim surrounding whitespace, lowercase."""
    return email.strip().lower()


def email_sha256(email: str) -> str:
    """sha256(lower(trim(email))) as 64 hex characters. Used by usage logs and marketing."""
    return hashlib.sha256(canonical_email(email).encode("utf-8")).hexdigest()


# --------------------------------------------------------------------------------------
# Time
# --------------------------------------------------------------------------------------


def parse_olist_ts(value: str) -> datetime | None:
    """Olist timestamps look like '2017-10-02 10:56:33' (naive, São Paulo local)."""
    return datetime.strptime(value, "%Y-%m-%d %H:%M:%S") if value else None


def local_to_utc(local: datetime) -> datetime:
    """Interpret a naive Olist timestamp as São Paulo time and convert to UTC.

    Brazil observed daylight saving time until 2019, so the offset is -3h or -2h depending
    on the date. zoneinfo handles that. Local times that don't exist (the skipped hour when
    clocks jump forward) resolve using the pre-transition offset; deterministic either way.
    """
    return local.replace(tzinfo=SAO_PAULO).astimezone(UTC)


def utc_to_local_naive(ts: datetime) -> datetime:
    return ts.astimezone(SAO_PAULO).replace(tzinfo=None)


def to_ms(ts: datetime) -> int:
    """Aware datetime -> integer epoch milliseconds."""
    return (ts - EPOCH) // timedelta(milliseconds=1)


def from_ms(ms: int) -> datetime:
    return EPOCH + timedelta(milliseconds=ms)


def iso_utc(ts: datetime) -> str:
    """'2017-10-02T13:56:33Z' (second precision)."""
    return ts.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


_DAY_CACHE: dict[int, str] = {}


def iso_ms(ms: int) -> str:
    """Epoch ms -> '2017-10-02T13:56:33.123Z'. Hand-rolled because it runs ~20M times
    in the usage-log generator and datetime.strftime is several times slower."""
    day, rem = divmod(ms, 86_400_000)
    day_str = _DAY_CACHE.get(day)
    if day_str is None:
        day_str = (date(1970, 1, 1) + timedelta(days=day)).isoformat()
        _DAY_CACHE[day] = day_str
    hour, rem = divmod(rem, 3_600_000)
    minute, rem = divmod(rem, 60_000)
    second, milli = divmod(rem, 1000)
    return f"{day_str}T{hour:02d}:{minute:02d}:{second:02d}.{milli:03d}Z"


def day_str(ms: int) -> str:
    """Epoch ms -> UTC date 'YYYY-MM-DD' (the partition key for daily files)."""
    return iso_ms(ms)[:10]


def daterange(start: date, end: date) -> Iterator[date]:
    """Dates in [start, end)."""
    d = start
    while d < end:
        yield d
        d += timedelta(days=1)


# --------------------------------------------------------------------------------------
# CSV helpers
# --------------------------------------------------------------------------------------


def read_csv(path: Path) -> Iterator[dict[str, str]]:
    # utf-8-sig strips the BOM that product_category_name_translation.csv starts with.
    with open(path, newline="", encoding="utf-8-sig") as fh:
        yield from csv.DictReader(fh)


def write_csv(path: Path, header: Sequence[str], rows: Iterable[Sequence[object]]) -> int:
    """Write rows deterministically (fixed '\\n' line endings). Returns the row count."""
    path.parent.mkdir(parents=True, exist_ok=True)
    count = 0
    with open(path, "w", newline="", encoding="utf-8") as fh:
        writer = csv.writer(fh, lineterminator="\n")
        writer.writerow(header)
        for row in rows:
            writer.writerow(row)
            count += 1
    return count


# --------------------------------------------------------------------------------------
# Olist data
# --------------------------------------------------------------------------------------

OLIST_FILES = {
    "customers": "olist_customers_dataset.csv",
    "geolocation": "olist_geolocation_dataset.csv",
    "order_items": "olist_order_items_dataset.csv",
    "order_payments": "olist_order_payments_dataset.csv",
    "order_reviews": "olist_order_reviews_dataset.csv",
    "orders": "olist_orders_dataset.csv",
    "products": "olist_products_dataset.csv",
    "sellers": "olist_sellers_dataset.csv",
    "category_translation": "product_category_name_translation.csv",
}


@dataclass(frozen=True, slots=True)
class Order:
    order_id: str
    customer_id: str
    customer_unique_id: str
    status: str
    purchase_local: datetime
    purchase_utc: datetime
    delivered_local: datetime | None
    estimated_local: datetime

    @property
    def is_late(self) -> bool:
        """Delivered on a later calendar day than estimated (estimates are date-only)."""
        return (
            self.delivered_local is not None
            and self.delivered_local.date() > self.estimated_local.date()
        )

    @property
    def days_late(self) -> int:
        if not self.is_late:
            return 0
        assert self.delivered_local is not None
        return (self.delivered_local.date() - self.estimated_local.date()).days


@dataclass(frozen=True, slots=True)
class Review:
    review_id: str
    order_id: str
    score: int
    created_local: datetime


@dataclass(frozen=True, slots=True)
class OrderItem:
    product_id: str
    price: Decimal
    freight: Decimal


@dataclass
class OlistData:
    orders: list[Order]  # sorted by order_id
    order_by_id: dict[str, Order]
    orders_by_customer: dict[str, list[Order]]  # customer_unique_id -> orders by purchase time
    items_by_order: dict[str, list[OrderItem]]
    payment_total_by_order: dict[str, Decimal]
    reviews_by_order: dict[str, list[Review]]
    address_by_customer_id: dict[str, tuple[str, str, str]]  # (city, state, zip prefix)
    category_by_product: dict[str, str]  # English name, raw Portuguese fallback, or ""

    @property
    def customer_unique_ids(self) -> list[str]:
        return sorted(self.orders_by_customer)

    def first_purchase_utc(self, customer_unique_id: str) -> datetime:
        return self.orders_by_customer[customer_unique_id][0].purchase_utc


def load_olist(olist_dir: Path) -> OlistData:
    """Parse the Olist CSVs the generators need (geolocation isn't needed)."""
    files = {k: olist_dir / v for k, v in OLIST_FILES.items()}

    unique_by_customer_id: dict[str, str] = {}
    address: dict[str, tuple[str, str, str]] = {}
    for row in read_csv(files["customers"]):
        unique_by_customer_id[row["customer_id"]] = row["customer_unique_id"]
        address[row["customer_id"]] = (
            row["customer_city"],
            row["customer_state"],
            row["customer_zip_code_prefix"],
        )

    orders: list[Order] = []
    for row in read_csv(files["orders"]):
        purchase_local = parse_olist_ts(row["order_purchase_timestamp"])
        estimated_local = parse_olist_ts(row["order_estimated_delivery_date"])
        assert purchase_local is not None and estimated_local is not None
        orders.append(
            Order(
                order_id=row["order_id"],
                customer_id=row["customer_id"],
                customer_unique_id=unique_by_customer_id[row["customer_id"]],
                status=row["order_status"],
                purchase_local=purchase_local,
                purchase_utc=local_to_utc(purchase_local),
                delivered_local=parse_olist_ts(row["order_delivered_customer_date"]),
                estimated_local=estimated_local,
            )
        )
    orders.sort(key=lambda o: o.order_id)

    by_customer: dict[str, list[Order]] = defaultdict(list)
    for o in orders:
        by_customer[o.customer_unique_id].append(o)
    for lst in by_customer.values():
        lst.sort(key=lambda o: (o.purchase_utc, o.order_id))

    items: dict[str, list[tuple[int, OrderItem]]] = defaultdict(list)
    for row in read_csv(files["order_items"]):
        items[row["order_id"]].append(
            (
                int(row["order_item_id"]),
                OrderItem(row["product_id"], Decimal(row["price"]), Decimal(row["freight_value"])),
            )
        )
    items_by_order = {k: [it for _, it in sorted(v, key=lambda t: t[0])] for k, v in items.items()}

    payments: dict[str, Decimal] = defaultdict(Decimal)
    for row in read_csv(files["order_payments"]):
        payments[row["order_id"]] += Decimal(row["payment_value"])

    reviews: dict[str, list[Review]] = defaultdict(list)
    for row in read_csv(files["order_reviews"]):
        created = parse_olist_ts(row["review_creation_date"])
        assert created is not None
        reviews[row["order_id"]].append(
            Review(row["review_id"], row["order_id"], int(row["review_score"]), created)
        )
    for lst in reviews.values():
        lst.sort(key=lambda r: (r.created_local, r.review_id))

    translation = {
        row["product_category_name"]: row["product_category_name_english"]
        for row in read_csv(files["category_translation"])
    }
    category = {}
    for row in read_csv(files["products"]):
        raw = row["product_category_name"]
        category[row["product_id"]] = translation.get(raw, raw)

    return OlistData(
        orders=orders,
        order_by_id={o.order_id: o for o in orders},
        orders_by_customer=dict(by_customer),
        items_by_order=items_by_order,
        payment_total_by_order=dict(payments),
        reviews_by_order=dict(reviews),
        address_by_customer_id=address,
        category_by_product=category,
    )
