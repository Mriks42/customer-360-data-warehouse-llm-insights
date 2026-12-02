"""The raw DDL is the contract with each source. These checks need no Snowflake and no Docker."""

import re
from pathlib import Path

from generators.marketing import HEADERS as MARKETING_HEADERS
from ingestion import ddl
from ingestion.postgres import PG_TABLES

SCHEMA_SQL = Path(__file__).parents[2] / "sources" / "postgres" / "schema.sql"
_PG_TABLE = re.compile(r"^CREATE TABLE (\w+) \(\n(.*?)\n\);", re.M | re.S)
# Column lines are indented exactly 4 spaces; continuation lines (CHECK lists, GENERATED
# expressions) are indented further and never match.
_PG_COLUMN = re.compile(
    r"^ {4}([a-z_]+) +(?:varchar|text|char|integer|smallint|bigint|numeric|timestamp|double|date)",
    re.M,
)


def postgres_columns() -> dict[str, list[str]]:
    return {
        name: _PG_COLUMN.findall(body) for name, body in _PG_TABLE.findall(SCHEMA_SQL.read_text())
    }


def test_ddl_parser_reads_every_table_with_metadata_columns():
    tables = ddl.raw_tables()
    assert "LOAD_LOG" in tables and len(tables) == 20
    for name, cols in tables.items():
        if name != "LOAD_LOG":
            assert [c for c, _ in cols][-2:] == ["_LOAD_ID", "_LOADED_AT"], name


def test_every_postgres_table_has_a_raw_table_with_the_same_columns():
    pg = postgres_columns()
    assert set(pg) == {t.name for t in PG_TABLES}
    for t in PG_TABLES:
        assert list(ddl.data_columns(t.raw_table)) == pg[t.name], t.name


def test_window_keys_exist_exactly_on_incremental_tables():
    for t in PG_TABLES:
        assert ddl.has_window_key(t.raw_table) == t.incremental, t.name
    for name in ("HELPDESK_TICKETS", "FX_RATES", "MARKETING_EMAIL_EVENTS"):
        assert ddl.has_window_key(name)
    assert not ddl.has_window_key("SALESFORCE_CONTACTS")  # full reload
    assert ddl.has_window_key("USAGE_SESSIONS")  # Spark output, by São Paulo day
    assert not ddl.has_window_key("USAGE_CUSTOMER_DAILY")  # rebuilt and reloaded in full


def test_marketing_raw_tables_match_the_export_headers():
    for table, header in MARKETING_HEADERS.items():
        raw = f"MARKETING_{table.upper()}"
        assert list(ddl.data_columns(raw)) == list(header), table
        assert all(t == "VARCHAR" for c, t in ddl.columns(raw) if not c.startswith("_")), table
