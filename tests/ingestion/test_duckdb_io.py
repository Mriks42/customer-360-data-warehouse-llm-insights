"""DuckDB raw loader: same tables and load semantics as Snowflake, on a real in-memory DuckDB.

The extract files come from the real Phase 2 extract code (Parquet writer, JSON envelopes,
marketing export checks), so these tests also show the two sinks read the same files.
"""

from datetime import date, datetime
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from ingestion import ddl, fx, helpdesk, marketing, postgres, salesforce
from ingestion.duckdb_io import DuckDBRawLoader, connect, create_table_sql, duckdb_type
from ingestion.files import write_ndjson_gz
from ingestion.snowflake_io import Extract, LoadError, TableLoad, Upload
from ingestion.windows import Window
from tests.ingestion.test_file_sources import write_export

ORDERS = postgres.PG_TABLES_BY_NAME["orders"]
JAN = Window(date(2017, 1, 1), date(2017, 2, 1))
FEB = Window(date(2017, 2, 1), date(2017, 3, 1))


@pytest.fixture
def loader():
    conn = connect(":memory:")
    ids = iter(f"{i:032x}" for i in range(1, 1000))
    ld = DuckDBRawLoader(conn, _new_id=lambda: next(ids))
    ld.init()
    yield ld
    conn.close()


def q(loader, sql, params=None):
    return loader.conn.execute(sql, params or {}).fetchall()


def order_row(order_id: str, updated: datetime) -> tuple:
    return (
        order_id,
        f"c_{order_id}",
        "delivered",
        updated,
        None,
        None,
        None,
        updated,
        updated,
        updated,
    )  # last value: _window_key = updated_at


def orders_extract(rows: list[tuple]):
    """An ExtractFn that writes Parquet exactly like postgres.extract does."""

    def fn(load_id: str, workdir: Path) -> Extract:
        path = workdir / "part-00000.parquet"
        n = postgres.write_parquet(iter([rows]), postgres.arrow_schema(ORDERS), path)
        return Extract("parquet", "x", [Upload(path, path.name)] if n else [], n)

    return fn


def json_extract(records: list[dict]):
    def fn(load_id: str, workdir: Path) -> Extract:
        path = workdir / "rows-00000.jsonl.gz"
        n = write_ndjson_gz(records, path)
        return Extract("json", "x", [Upload(path, path.name)] if n else [], n)

    return fn


# ---- types and tables --------------------------------------------------------------------


def test_every_type_in_the_raw_contract_has_a_duckdb_mapping():
    types = {t for cols in ddl.raw_tables().values() for _, t in cols}
    assert {t: duckdb_type(t) for t in types}  # raises on any unmapped type
    assert duckdb_type("NUMBER(10, 2)") == "DECIMAL(10, 2)"
    assert duckdb_type("NUMBER(38, 0)") == "BIGINT"
    assert duckdb_type("VARCHAR(32)") == "VARCHAR"
    assert duckdb_type("TIMESTAMP_NTZ") == "TIMESTAMP"
    assert duckdb_type("TIMESTAMP_TZ") == "TIMESTAMPTZ"
    assert duckdb_type("VARIANT") == "JSON"
    with pytest.raises(ValueError, match="GEOGRAPHY"):
        duckdb_type("GEOGRAPHY")


def test_init_creates_every_raw_table_with_the_contract_columns_in_order(loader):
    for table, cols in ddl.raw_tables().items():
        got = q(loader, f"DESCRIBE RAW.{table}")
        assert [r[0].upper() for r in got] == [c for c, _ in cols], table
    assert "CREATE OR REPLACE TABLE" in create_table_sql("RAW", "FX_RATES", replace=True)


def test_session_time_zone_is_utc(loader):
    assert q(loader, "SELECT current_setting('TimeZone')") == [("UTC",)]


# ---- incremental Parquet loads -----------------------------------------------------------


def test_window_load_replaces_only_its_window_and_is_safe_to_rerun(loader):
    jan = [order_row("a", datetime(2017, 1, 5, 10)), order_row("b", datetime(2017, 1, 31, 23))]
    feb = [order_row("c", datetime(2017, 2, 1, 0))]
    loader.run(TableLoad("postgres", "POSTGRES_ORDERS", JAN), orders_extract(jan))
    loader.run(TableLoad("postgres", "POSTGRES_ORDERS", FEB), orders_extract(feb))
    again = loader.run(TableLoad("postgres", "POSTGRES_ORDERS", JAN), orders_extract(jan))

    assert (again.rows_extracted, again.rows_loaded, again.rows_deleted) == (2, 2, 2)
    assert q(loader, "SELECT order_id FROM RAW.POSTGRES_ORDERS ORDER BY 1") == [
        ("a",),
        ("b",),
        ("c",),
    ]
    # metadata: the load id of the latest load, and a load time
    assert q(loader, "SELECT DISTINCT _load_id FROM RAW.POSTGRES_ORDERS WHERE order_id = 'a'") == [
        (again.load_id,)
    ]
    assert q(loader, "SELECT count(*) FROM RAW.POSTGRES_ORDERS WHERE _loaded_at IS NULL") == [(0,)]


def test_one_big_window_gives_the_same_rows_as_month_windows(loader):
    rows = [order_row("a", datetime(2017, 1, 5)), order_row("c", datetime(2017, 2, 3))]
    for w in Window(JAN.start, FEB.end).chunks("month"):
        in_w = [r for r in rows if w.start_ts <= r[-1] < w.end_ts]
        loader.run(TableLoad("postgres", "POSTGRES_ORDERS", w), orders_extract(in_w))
    months = q(loader, "SELECT order_id, updated_at FROM RAW.POSTGRES_ORDERS ORDER BY 1")
    loader.run(
        TableLoad("postgres", "POSTGRES_ORDERS", Window(JAN.start, FEB.end)), orders_extract(rows)
    )
    assert q(loader, "SELECT order_id, updated_at FROM RAW.POSTGRES_ORDERS ORDER BY 1") == months


def test_an_empty_window_deletes_that_window(loader):
    loader.run(
        TableLoad("postgres", "POSTGRES_ORDERS", JAN),
        orders_extract([order_row("a", datetime(2017, 1, 5))]),
    )
    result = loader.run(TableLoad("postgres", "POSTGRES_ORDERS", JAN), orders_extract([]))
    assert (result.rows_loaded, result.rows_deleted) == (0, 1)
    assert q(loader, "SELECT count(*) FROM RAW.POSTGRES_ORDERS") == [(0,)]


def test_decimals_stay_exact(loader):
    items = postgres.PG_TABLES_BY_NAME["order_items"]
    rows = [("o1", 1, "p", "s", datetime(2017, 1, 2), 0.1, 0.2, datetime(2017, 1, 3))]

    def fn(load_id, workdir):
        from decimal import Decimal

        path = workdir / "part-00000.parquet"
        fixed = [(*r[:5], Decimal("19.99"), Decimal("0.01"), r[7]) for r in rows]
        n = postgres.write_parquet(iter([fixed]), postgres.arrow_schema(items), path)
        return Extract("parquet", "x", [Upload(path, path.name)], n)

    loader.run(TableLoad("postgres", "POSTGRES_ORDER_ITEMS", JAN), fn)
    assert q(
        loader, "SELECT CAST(price + freight_value AS VARCHAR) FROM RAW.POSTGRES_ORDER_ITEMS"
    ) == [("20.00",)]


# ---- full reloads ------------------------------------------------------------------------


def test_full_reload_replaces_the_whole_table(loader):
    sellers = postgres.PG_TABLES_BY_NAME["sellers"]

    def fn(ids):
        def extract(load_id, workdir):
            path = workdir / "part-00000.parquet"
            n = postgres.write_parquet(
                iter([[(i, "01037", "sp", "SP") for i in ids]]),
                postgres.arrow_schema(sellers),
                path,
            )
            return Extract("parquet", "x", [Upload(path, path.name)], n)

        return extract

    loader.run(TableLoad("postgres", "POSTGRES_SELLERS", None), fn(["s1", "s2"]))
    result = loader.run(TableLoad("postgres", "POSTGRES_SELLERS", None), fn(["s3"]))
    assert result.rows_deleted == 2
    assert q(loader, "SELECT seller_id, seller_zip_code_prefix FROM RAW.POSTGRES_SELLERS") == [
        ("s3", "01037")  # the zip keeps its leading zero
    ]


# ---- JSON (API) sources ------------------------------------------------------------------


def test_helpdesk_payload_lands_as_json_with_its_window_key(loader):
    ticket = {
        "ticket_id": 7,
        "updated_at": "2017-01-10T00:35:17Z",
        "requester_email": "A@x.com",
        "comments": [{"comment_id": 1, "body": "hi"}],
        "order_reference": None,
    }
    loader.run(
        TableLoad("helpdesk", "HELPDESK_TICKETS", JAN), json_extract([helpdesk.envelope(ticket)])
    )
    got = q(
        loader,
        "SELECT ticket_id, CAST(updated_at AS VARCHAR), payload->>'requester_email', "
        "json_array_length(payload->'comments'), _window_key FROM RAW.HELPDESK_TICKETS",
    )
    assert got == [(7, "2017-01-10 00:35:17+00", "A@x.com", 1, datetime(2017, 1, 10, 0, 35, 17))]
    # the document is kept as sent: a null key stays, no keys are added
    assert q(loader, "SELECT json_keys(payload) FROM RAW.HELPDESK_TICKETS")[0][0] == [
        "ticket_id",
        "updated_at",
        "requester_email",
        "comments",
        "order_reference",
    ]


def test_salesforce_has_no_window_key_and_reloads_in_full(loader):
    rec = {
        "attributes": {"type": "Contact"},
        "Id": "003xx0000000001AAA",
        "Email": "a@x.com",
        "SystemModstamp": "2026-12-01T10:15:30.000+0000",
        "Tier__c": "Gold",
    }
    loader.run(
        TableLoad("salesforce", "SALESFORCE_CONTACTS", None),
        json_extract([salesforce.envelope(rec)]),
    )
    got = q(
        loader,
        "SELECT id, CAST(system_modstamp AS VARCHAR), payload->>'Tier__c', "
        "payload->'attributes' FROM RAW.SALESFORCE_CONTACTS",
    )
    assert got == [("003xx0000000001AAA", "2026-12-01 10:15:30+00", "Gold", None)]


def test_fx_rate_keeps_full_precision(loader):
    loader.run(
        TableLoad("fx", "FX_RATES", JAN), json_extract([fx.envelope(date(2017, 1, 2), 0.30659)])
    )
    got = q(loader, "SELECT rate_date, CAST(payload->>'rate' AS DOUBLE) FROM RAW.FX_RATES")
    assert got == [(date(2017, 1, 2), 0.30659)]


# ---- CSV (marketing exports) -------------------------------------------------------------


def test_csv_rows_get_their_stage_path_and_file_day(loader, tmp_path):
    w = Window(date(2017, 3, 28), date(2017, 3, 30))
    write_export(tmp_path, "ad_spend", date(2017, 3, 28), ["2017-03-28,display,di_1,100,3,5.10"])
    write_export(tmp_path, "ad_spend", date(2017, 3, 29), ["2017-03-29,display,di_1,90,,4.00"])
    loader.run(
        TableLoad("marketing", "MARKETING_AD_SPEND", w),
        lambda load_id, wd: marketing.extract(tmp_path, "ad_spend", w),
    )
    got = q(
        loader,
        'SELECT "date", clicks, spend_brl, _source_file, _window_key '
        "FROM RAW.MARKETING_AD_SPEND ORDER BY 1",
    )
    assert got == [
        (
            "2017-03-28",
            "3",
            "5.10",
            "marketing/ad_spend/dt=2017-03-28/ad_spend_2017-03-28.csv",
            date(2017, 3, 28),
        ),
        # empty field -> NULL (FF_CSV has EMPTY_FIELD_AS_NULL = TRUE in Snowflake)
        (
            "2017-03-29",
            None,
            "4.00",
            "marketing/ad_spend/dt=2017-03-29/ad_spend_2017-03-29.csv",
            date(2017, 3, 29),
        ),
    ]


# ---- failures roll back and are logged ---------------------------------------------------


def test_row_count_mismatch_rolls_back_and_logs_failure(loader):
    good = [order_row("a", datetime(2017, 1, 5))]
    loader.run(TableLoad("postgres", "POSTGRES_ORDERS", JAN), orders_extract(good))

    def lying(load_id, workdir):
        ex = orders_extract([order_row("b", datetime(2017, 1, 6))])(load_id, workdir)
        ex.rows = 5  # the extractor claims more rows than the file holds
        return ex

    with pytest.raises(LoadError, match="inserted 1 rows, extracted 5"):
        loader.run(TableLoad("postgres", "POSTGRES_ORDERS", JAN), lying)
    assert q(loader, "SELECT order_id FROM RAW.POSTGRES_ORDERS") == [("a",)]  # unchanged
    assert q(
        loader, "SELECT status, error LIKE 'LoadError%' FROM RAW.LOAD_LOG ORDER BY started_at"
    ) == [("succeeded", None), ("failed", True)]


def test_missing_data_column_fails_loudly(loader, tmp_path):
    def fn(load_id, workdir):
        path = workdir / "part-00000.parquet"
        pq.write_table(pa.table({"order_id": ["a"]}), path)
        return Extract("parquet", "x", [Upload(path, path.name)], 1)

    with pytest.raises(LoadError, match="CUSTOMER_ID is missing"):
        loader.run(TableLoad("postgres", "POSTGRES_ORDERS", JAN), fn)
    assert q(loader, "SELECT count(*) FROM RAW.POSTGRES_ORDERS") == [(0,)]


def test_load_log_records_counts(loader):
    result = loader.run(
        TableLoad("postgres", "POSTGRES_ORDERS", JAN),
        orders_extract([order_row("a", datetime(2017, 1, 5))]),
    )
    got = q(
        loader,
        "SELECT source, table_name, window_start, window_end, status, rows_extracted, "
        "rows_loaded, files FROM RAW.LOAD_LOG WHERE load_id = $id",
        {"id": result.load_id},
    )
    assert got == [("postgres", "POSTGRES_ORDERS", JAN.start, JAN.end, "succeeded", 1, 1, 1)]
