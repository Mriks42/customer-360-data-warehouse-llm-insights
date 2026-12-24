"""Cut the ~1% Olist sample that CI runs the whole pipeline on (tests/fixtures/olist_sample/).

CI has no Kaggle download and no copy of the full dataset, so the repo carries a small,
consistent slice of it. Consistent means every reference resolves inside the slice:

    customers   people whose sha256(customer_unique_id) falls in the first 1% (stable:
                the same people on every run, unlike Python's salted hash())
    orders      every order of those people (customer_id is per order: Olist's trap)
    items, payments, reviews   of those orders
    products, sellers          referenced by those items
    geolocation rows for the zip prefixes of those customers and sellers, at most
                GEO_ROWS_PER_PREFIX per prefix (the full table has ~1M rows; a few per
                prefix still exercises the dedup rule)
    category translation       copied whole (71 rows)

Records are copied byte for byte (quoting, empty fields, embedded newlines in review
text), so the loader sees exactly what it sees on the full files.

Run once, after downloading Olist into data/olist/:
    uv run python -m scripts.make_ci_sample
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import shutil
import sys
from collections.abc import Iterator
from pathlib import Path

from generators.config import REPO_ROOT, default_paths

OUT_DIR = REPO_ROOT / "tests" / "fixtures" / "olist_sample"
SAMPLE_PER_10K = 100  # 1%
GEO_ROWS_PER_PREFIX = 5
TRANSLATION = "product_category_name_translation.csv"


def in_sample(customer_unique_id: str) -> bool:
    bucket = int(hashlib.sha256(customer_unique_id.encode()).hexdigest()[:8], 16) % 10_000
    return bucket < SAMPLE_PER_10K


def records(path: Path) -> Iterator[tuple[dict[str, str], str]]:
    """(parsed row, the exact text of that record) for each record after the header.

    csv.reader consumes only the lines of the record it returns, so the lines read since
    the previous record are exactly this record's text (one line, or several when a
    quoted review comment contains newlines).
    """
    with open(path, newline="", encoding="utf-8") as fh:
        consumed: list[str] = []

        def lines() -> Iterator[str]:
            for line in fh:
                consumed.append(line)
                yield line

        reader = csv.reader(lines())
        header = next(reader)
        consumed.clear()
        for values in reader:
            text = "".join(consumed)
            consumed.clear()
            yield dict(zip(header, values, strict=True)), text


def header_line(path: Path) -> str:
    with open(path, newline="", encoding="utf-8") as fh:
        return fh.readline()


def write(src: Path, dst: Path, keep) -> int:
    n = 0
    with open(dst, "w", newline="", encoding="utf-8") as out:
        out.write(header_line(src))
        for row, text in records(src):
            if keep(row):
                out.write(text)
                n += 1
    return n


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--olist-dir", type=Path, default=default_paths().olist)
    parser.add_argument("--out", type=Path, default=OUT_DIR)
    args = parser.parse_args(argv)
    src, out = args.olist_dir, args.out
    out.mkdir(parents=True, exist_ok=True)

    def f(name: str) -> Path:
        return src / f"olist_{name}_dataset.csv"

    customer_ids, zips = set(), set()
    for row, _ in records(f("customers")):
        if in_sample(row["customer_unique_id"]):
            customer_ids.add(row["customer_id"])
            zips.add(row["customer_zip_code_prefix"])
    order_ids = {r["order_id"] for r, _ in records(f("orders")) if r["customer_id"] in customer_ids}
    product_ids, seller_ids = set(), set()
    for row, _ in records(f("order_items")):
        if row["order_id"] in order_ids:
            product_ids.add(row["product_id"])
            seller_ids.add(row["seller_id"])
    for row, _ in records(f("sellers")):
        if row["seller_id"] in seller_ids:
            zips.add(row["seller_zip_code_prefix"])

    geo_seen: dict[str, int] = {}

    def keep_geo(row: dict[str, str]) -> bool:
        prefix = row["geolocation_zip_code_prefix"]
        if prefix not in zips or geo_seen.get(prefix, 0) >= GEO_ROWS_PER_PREFIX:
            return False
        geo_seen[prefix] = geo_seen.get(prefix, 0) + 1
        return True

    plan = {
        "customers": lambda r: r["customer_id"] in customer_ids,
        "orders": lambda r: r["order_id"] in order_ids,
        "order_items": lambda r: r["order_id"] in order_ids,
        "order_payments": lambda r: r["order_id"] in order_ids,
        "order_reviews": lambda r: r["order_id"] in order_ids,
        "products": lambda r: r["product_id"] in product_ids,
        "sellers": lambda r: r["seller_id"] in seller_ids,
        "geolocation": keep_geo,
    }
    for name, keep in plan.items():
        n = write(f(name), out / f(name).name, keep)
        print(f"{f(name).name:<40} {n:>6,} rows")
    shutil.copyfile(src / TRANSLATION, out / TRANSLATION)
    print(f"{TRANSLATION:<40} copied")
    return 0


if __name__ == "__main__":
    sys.exit(main())
