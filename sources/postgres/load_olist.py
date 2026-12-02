"""Load the Olist CSVs, plus the generated customer_accounts table, into Postgres.

Idempotent and atomic: one transaction drops the schema, recreates it from schema.sql,
COPYs every table and checks row counts. Running it twice gives the same result, and a
failure part-way rolls back to whatever was there before.

Why COPY: it streams the file to the server in one command; the 1M-row geolocation
table loads in seconds, versus minutes with row-by-row INSERTs.

Run:  uv run --env-file .env python -m sources.postgres.load_olist
"""

from __future__ import annotations

import argparse
import csv
import os
import re
import time
from pathlib import Path

import psycopg
from psycopg import sql

from generators.common import OLIST_FILES, read_csv
from generators.config import Paths, default_paths

SCHEMA_SQL = Path(__file__).with_name("schema.sql")

# Load order respects foreign keys. customer_accounts (generated) is loaded from the
# identity spine between sellers and customers.
CSV_TABLES: tuple[tuple[str, str], ...] = (
    ("product_category_name_translation", "category_translation"),
    ("products", "products"),
    ("sellers", "sellers"),
    ("customers", "customers"),
    ("orders", "orders"),
    ("order_items", "order_items"),
    ("order_payments", "order_payments"),
    ("order_reviews", "order_reviews"),
    ("geolocation", "geolocation"),
)


def connect(**overrides: str) -> psycopg.Connection:
    """Connect with settings from the environment (.env via `uv run --env-file .env`)."""
    params = {
        "host": os.environ.get("POSTGRES_HOST", "localhost"),
        "port": os.environ.get("POSTGRES_PORT", "5432"),
        "dbname": os.environ["POSTGRES_DB"],
        "user": os.environ["POSTGRES_USER"],
        "password": os.environ["POSTGRES_PASSWORD"],
    }
    params.update(overrides)
    return psycopg.connect(**params)


def _csv_header(path: Path) -> list[str]:
    with open(path, newline="", encoding="utf-8-sig") as fh:
        return next(csv.reader(fh))


def _csv_row_count(path: Path) -> int:
    # Count parsed records, not lines: review comments contain embedded newlines.
    return sum(1 for _ in read_csv(path))


def _copy_csv(cur: psycopg.Cursor, table: str, path: Path) -> None:
    columns = _csv_header(path)  # table columns are named exactly like the CSV header
    stmt = sql.SQL("COPY {} ({}) FROM STDIN WITH (FORMAT csv, HEADER true)").format(
        sql.Identifier(table), sql.SQL(", ").join(map(sql.Identifier, columns))
    )
    with cur.copy(stmt) as copy, open(path, "rb") as fh:
        while chunk := fh.read(1 << 20):
            copy.write(chunk)


def _copy_customer_accounts(cur: psycopg.Cursor, identity_dir: Path) -> int:
    stmt = (
        "COPY customer_accounts (customer_unique_id, email, first_name, last_name, created_at) "
        "FROM STDIN"
    )
    n = 0
    with cur.copy(stmt) as copy:
        for row in read_csv(identity_dir / "customers.csv"):
            copy.write_row(
                (
                    row["customer_unique_id"],
                    row["email"],
                    row["first_name"],
                    row["last_name"],
                    row["first_purchase_local"],
                )
            )
            n += 1
    return n


def load(conn: psycopg.Connection, paths: Paths, schema: str = "olist") -> dict[str, int]:
    """Rebuild `schema` from scratch. Returns {table: row count}. Raises on any mismatch."""
    if not re.fullmatch(r"[a-z_][a-z0-9_]*", schema):
        raise ValueError(f"invalid schema name: {schema!r}")
    files = {key: paths.olist / name for key, name in OLIST_FILES.items()}
    expected: dict[str, int] = {}

    with conn.transaction(), conn.cursor() as cur:
        cur.execute(sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier(schema)))
        cur.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))
        cur.execute(sql.SQL("SET LOCAL search_path TO {}").format(sql.Identifier(schema)))
        cur.execute(SCHEMA_SQL.read_text())

        for table, key in CSV_TABLES:
            if table == "customers":  # accounts must exist before customers reference them
                expected["customer_accounts"] = _copy_customer_accounts(cur, paths.identity)
            _copy_csv(cur, table, files[key])
            expected[table] = _csv_row_count(files[key])

        actual: dict[str, int] = {}
        for table in expected:
            cur.execute(sql.SQL("SELECT count(*) FROM {}").format(sql.Identifier(table)))
            actual[table] = cur.fetchone()[0]
        mismatches = {t: (expected[t], actual[t]) for t in expected if expected[t] != actual[t]}
        if mismatches:
            raise RuntimeError(f"row count mismatch (expected, loaded): {mismatches}")
        cur.execute("ANALYZE")
    return actual


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Load Olist into Postgres")
    parser.add_argument("--schema", default="olist")
    args = parser.parse_args(argv)

    started = time.perf_counter()
    with connect() as conn:
        counts = load(conn, default_paths(), args.schema)
    print(f"Loaded schema '{args.schema}' in {time.perf_counter() - started:.1f}s")
    for table, n in counts.items():
        print(f"  {table:<36} {n:>10,}")


if __name__ == "__main__":
    main()
