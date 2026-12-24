import re
from datetime import date, datetime
from decimal import Decimal

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from ingestion import postgres
from ingestion.postgres import PG_TABLES_BY_NAME, arrow_schema, arrow_type, build_query
from ingestion.windows import Window, simulated_history


def test_orders_query_selects_ddl_columns_and_filters_on_updated_at():
    q = build_query(PG_TABLES_BY_NAME["orders"])
    assert q.startswith("SELECT t.order_id, t.customer_id, t.order_status,")
    assert "t.updated_at AS _window_key FROM olist.orders t" in q
    assert q.endswith("WHERE t.updated_at >= %(start)s AND t.updated_at < %(end)s")


def test_children_travel_with_their_order():
    for name in ("order_items", "order_payments"):
        q = build_query(PG_TABLES_BY_NAME[name])
        assert f"FROM olist.{name} t JOIN olist.orders o USING (order_id)" in q
        assert "o.updated_at AS _window_key" in q
        assert "WHERE o.updated_at >= %(start)s AND o.updated_at < %(end)s" in q


@pytest.mark.parametrize("name", list(PG_TABLES_BY_NAME))
def test_every_table_in_a_query_is_schema_qualified(name):
    """No query may depend on the search_path. A bare name resolves only when the
    login role is named like the schema (the local role is `olist`; CI's is not)."""
    q = build_query(PG_TABLES_BY_NAME[name])
    tables = re.findall(r"\b(?:FROM|JOIN)\s+([\w.]+)", q)
    assert tables, q
    assert all(t.startswith("olist.") for t in tables), tables


def test_reference_tables_are_full_reloads_without_where():
    q = build_query(PG_TABLES_BY_NAME["geolocation"])
    assert "WHERE" not in q and "_window_key" not in q


def test_incremental_table_requires_a_window(tmp_path):
    with pytest.raises(ValueError, match="window is required"):
        postgres.extract(None, PG_TABLES_BY_NAME["orders"], None, "id", tmp_path)


@pytest.mark.parametrize(
    "sf, arrow",
    [
        ("VARCHAR(32)", pa.string()),
        ("VARCHAR", pa.string()),
        ("NUMBER(38, 0)", pa.int64()),
        ("NUMBER(10, 2)", pa.decimal128(10, 2)),
        ("TIMESTAMP_NTZ", pa.timestamp("us")),
        ("FLOAT", pa.float64()),
    ],
)
def test_arrow_types_follow_the_ddl(sf, arrow):
    assert arrow_type(sf) == arrow


def test_parquet_round_trip_keeps_exact_decimals_and_naive_timestamps(tmp_path):
    table = PG_TABLES_BY_NAME["order_payments"]
    schema = arrow_schema(table)
    assert schema.names == [
        "order_id",
        "payment_sequential",
        "payment_type",
        "payment_installments",
        "payment_value",
        "_window_key",
    ]
    ts = datetime(2017, 10, 15, 23, 59, 59)
    rows = [("o1", 1, "voucher", 1, Decimal("10.05"), ts), ("o1", 2, "credit_card", 3, None, ts)]
    path = tmp_path / "p.parquet"
    assert postgres.write_parquet(iter([rows[:1], [], rows[1:]]), schema, path) == 2
    back = pq.read_table(path)
    assert back.schema == schema
    assert back.column("payment_value").to_pylist() == [Decimal("10.05"), None]
    assert back.column("_window_key").to_pylist() == [ts, ts]


def test_no_rows_means_no_file(tmp_path):
    path = tmp_path / "p.parquet"
    schema = arrow_schema(PG_TABLES_BY_NAME["sellers"])
    assert postgres.write_parquet(iter([[]]), schema, path) == 0
    assert not path.exists()


# --------------------------------------------------------------------------------------
# Integration: against the Docker Postgres loaded by `make load-postgres`
# --------------------------------------------------------------------------------------


@pytest.fixture(scope="module")
def pg():
    from sources.postgres.load_olist import connect

    conn = connect()
    yield conn
    conn.close()


def _count(conn, sql, params=None) -> int:
    with conn.cursor() as cur:
        cur.execute(sql, params)
        return cur.fetchone()[0]


@pytest.mark.integration
@pytest.mark.parametrize("name", list(PG_TABLES_BY_NAME))
def test_query_columns_exist_in_postgres(pg, name):
    """The DDL contract holds against the live database (a renamed column would fail here)."""
    table = PG_TABLES_BY_NAME[name]
    with pg.cursor() as cur:
        params = (
            {"start": datetime(2000, 1, 1), "end": datetime(2100, 1, 1)}
            if table.incremental
            else None
        )
        cur.execute(build_query(table) + " LIMIT 0", params)
        names = [d.name for d in cur.description]
    pg.rollback()
    assert names == list(arrow_schema(table).names)


@pytest.mark.integration
def test_window_extract_matches_a_direct_count(pg, tmp_path):
    w = Window(date(2017, 11, 1), date(2017, 12, 1))
    ex = postgres.extract(pg, PG_TABLES_BY_NAME["orders"], w, "abc", tmp_path)
    expected = _count(
        pg,
        "SELECT count(*) FROM olist.orders WHERE updated_at >= %s AND updated_at < %s",
        (w.start_ts, w.end_ts),
    )
    assert ex.rows == expected > 0
    assert pq.read_table(ex.uploads[0].local).num_rows == expected


@pytest.mark.integration
@pytest.mark.parametrize("name", ["orders", "order_items", "order_payments", "order_reviews"])
def test_monthly_windows_tile_every_row_exactly_once(pg, name):
    """Summing month-window counts over the simulated history gives the table's total."""
    table = PG_TABLES_BY_NAME[name]
    query = f"SELECT count(*) FROM ({build_query(table)}) q"  # windowed tables only
    total = sum(
        _count(pg, query, {"start": w.start_ts, "end": w.end_ts})
        for w in simulated_history().chunks("month")
    )
    assert total == _count(pg, f"SELECT count(*) FROM olist.{name}")
