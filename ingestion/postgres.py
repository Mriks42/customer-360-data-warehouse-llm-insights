"""Postgres (Olist OLTP) -> Parquet extract files.

Which tables load incrementally, and on what:
- orders: window on updated_at (derived in Phase 1 as the latest lifecycle timestamp).
- order_items, order_payments: no timestamp of their own. They travel with their order, so
  they're extracted by joining to the orders in the window and carry the order's
  updated_at as their window key.
- order_reviews: window on review_answer_timestamp, the latest timestamp on a review.
- everything else: full reload. These tables have no change timestamp, and guessing at
  what changed would silently miss updates. They're small enough to reload every run.

Windows compare naive São Paulo timestamps with naive São Paulo midnights, so a window is
a São Paulo day (Olist stores local time with no offset).

Why Parquet: the column types travel with the data (DECIMAL stays exact, timestamps stay
timestamps), and there's no CSV quoting or NULL ambiguity. Olist review text contains
commas, quotes and newlines. Rows stream through a server-side cursor in batches, so
memory stays flat even for the 1M-row geolocation table.
"""

from __future__ import annotations

import re
from collections.abc import Iterator, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from ingestion import ddl
from ingestion.snowflake_io import Extract, Upload, extract_stage_root
from ingestion.windows import Window

SOURCE = "postgres"
PG_SCHEMA = "olist"
BATCH_ROWS = 50_000


@dataclass(frozen=True)
class PgTable:
    name: str  # Postgres table
    # For windowed tables: FROM/JOIN clause, the window column, and the alias to select from.
    from_sql: str
    window_column: str | None = None

    @property
    def raw_table(self) -> str:
        return f"POSTGRES_{self.name.upper()}"

    @property
    def incremental(self) -> bool:
        return self.window_column is not None


PG_TABLES: tuple[PgTable, ...] = (
    PgTable("product_category_name_translation", "product_category_name_translation t"),
    PgTable("products", "products t"),
    PgTable("sellers", "sellers t"),
    PgTable("customer_accounts", "customer_accounts t"),
    PgTable("customers", "customers t"),
    PgTable("geolocation", "geolocation t"),
    PgTable("orders", "orders t", window_column="t.updated_at"),
    # Every table in from_sql is schema-qualified, the joined one too: an unqualified
    # name only resolves if the login role happens to be named like the schema
    # (Postgres searches "$user" first). Locally it was; in CI it isn't.
    PgTable(
        "order_items",
        f"order_items t JOIN {PG_SCHEMA}.orders o USING (order_id)",
        "o.updated_at",
    ),
    PgTable(
        "order_payments",
        f"order_payments t JOIN {PG_SCHEMA}.orders o USING (order_id)",
        "o.updated_at",
    ),
    PgTable("order_reviews", "order_reviews t", window_column="t.review_answer_timestamp"),
)
PG_TABLES_BY_NAME = {t.name: t for t in PG_TABLES}


def build_query(table: PgTable) -> str:
    """SELECT exactly the raw table's columns, in DDL order (the DDL is the contract)."""
    cols = [f"t.{c}" for c in ddl.data_columns(table.raw_table)]
    if table.incremental:
        cols.append(f"{table.window_column} AS _window_key")
        where = f" WHERE {table.window_column} >= %(start)s AND {table.window_column} < %(end)s"
    else:
        where = ""
    return f"SELECT {', '.join(cols)} FROM {PG_SCHEMA}.{table.from_sql}{where}"


# --------------------------------------------------------------------------------------
# Snowflake DDL type -> Arrow type, so Parquet files carry exactly the raw table's types.
# --------------------------------------------------------------------------------------

_NUMBER = re.compile(r"NUMBER\((\d+), (\d+)\)")


def arrow_type(snowflake_type: str) -> pa.DataType:
    t = snowflake_type.upper()
    if t.startswith("VARCHAR"):
        return pa.string()
    if t == "TIMESTAMP_NTZ":
        return pa.timestamp("us")
    if t == "FLOAT":
        return pa.float64()
    if t == "DATE":
        return pa.date32()
    if m := _NUMBER.fullmatch(t):
        precision, scale = int(m[1]), int(m[2])
        return pa.int64() if scale == 0 else pa.decimal128(precision, scale)
    raise ValueError(f"no Arrow mapping for Snowflake type {snowflake_type}")


def arrow_schema(table: PgTable) -> pa.Schema:
    fields = [
        pa.field(c.lower(), arrow_type(t))
        for c, t in ddl.columns(table.raw_table)
        if not c.startswith("_") or (c == "_WINDOW_KEY" and table.incremental)
    ]
    return pa.schema(fields)


def write_parquet(batches: Iterator[Sequence[tuple]], schema: pa.Schema, path: Path) -> int:
    """Write row batches to one Parquet file (one row group per batch). Returns row count.

    No file is created when there are no rows.
    """
    writer, rows = None, 0
    try:
        for batch in batches:
            if not batch:
                continue
            cols = list(zip(*batch, strict=True))
            arrays = [pa.array(col, type=f.type) for col, f in zip(cols, schema, strict=True)]
            if writer is None:
                writer = pq.ParquetWriter(path, schema)
            writer.write_table(pa.Table.from_arrays(arrays, schema=schema))
            rows += len(batch)
    finally:
        if writer is not None:
            writer.close()
    return rows


def _fetch_batches(conn: Any, query: str, params: dict | None) -> Iterator[list[tuple]]:
    # A named cursor is server-side: Postgres sends rows in batches instead of all at once.
    with conn.transaction(), conn.cursor(name="c360_extract") as cur:
        cur.execute(query, params)
        while batch := cur.fetchmany(BATCH_ROWS):
            yield batch


def extract(conn: Any, table: PgTable, window: Window | None, load_id: str, workdir: Path):
    """Extract one table (one window, or all of it) to a Parquet file."""
    if table.incremental and window is None:
        raise ValueError(f"{table.name} is incremental: a window is required")
    params = {"start": window.start_ts, "end": window.end_ts} if table.incremental else None
    path = workdir / "part-00000.parquet"
    rows = write_parquet(
        _fetch_batches(conn, build_query(table), params), arrow_schema(table), path
    )
    uploads = [Upload(path, path.name)] if rows else []
    return Extract("parquet", extract_stage_root(SOURCE, table.raw_table, load_id), uploads, rows)
