from datetime import date
from pathlib import Path

import pytest

from ingestion.snowflake_io import (
    Extract,
    LoadError,
    RawLoader,
    TableLoad,
    Upload,
    ident,
    stage_path,
)
from ingestion.windows import Window
from tests.ingestion.fakes import FakeConnection

WINDOW = Window(date(2017, 5, 1), date(2017, 6, 1))


def loader(conn: FakeConnection) -> RawLoader:
    return RawLoader(conn, upload_threads=1, _new_id=lambda: "abcdef1234567890")


def parquet_extract(rows: int, n_files: int = 1):
    def fn(load_id: str, workdir: Path) -> Extract:
        uploads = []
        for i in range(n_files if rows else 0):
            f = workdir / f"part-{i:05d}.parquet"
            f.write_bytes(b"x" * 10)
            uploads.append(Upload(f, f.name))
        return Extract("parquet", f"extracts/postgres/postgres_orders/{load_id}", uploads, rows)

    return fn


def test_window_load_runs_statements_in_the_right_order():
    conn = FakeConnection(copy_rows=[42], insert_rowcount=42, delete_rowcount=40)
    result = loader(conn).run(TableLoad("postgres", "POSTGRES_ORDERS", WINDOW), parquet_extract(42))

    assert conn.verbs() == [
        "ALTER",  # query tag
        "INSERT",  # load log: running (autocommit, before extraction)
        "CREATE",  # temporary table LIKE the raw table
        "PUT",
        "COPY",
        "UPDATE",  # fill _LOAD_ID / _LOADED_AT in the temp table
        "BEGIN",
        "DELETE",
        "INSERT",
        "UPDATE",  # load log: succeeded, inside the same transaction as the data
        "COMMIT",
        "DROP",  # after COMMIT: DDL would otherwise auto-commit the transaction
    ]
    assert (result.rows_extracted, result.rows_loaded, result.rows_deleted) == (42, 42, 40)


def test_window_delete_filters_on_the_window_key_with_bound_dates():
    conn = FakeConnection(copy_rows=[1], insert_rowcount=1)
    loader(conn).run(TableLoad("postgres", "POSTGRES_ORDERS", WINDOW), parquet_extract(1))
    [(sql, params)] = [(s, p) for s, p in conn.statements if s.startswith("DELETE")]
    assert sql == (
        "DELETE FROM RAW.POSTGRES_ORDERS WHERE _WINDOW_KEY >= %(start)s AND _WINDOW_KEY < %(end)s"
    )
    assert (params["start"], params["end"]) == (WINDOW.start, WINDOW.end)


def test_full_reload_deletes_the_whole_table():
    conn = FakeConnection(copy_rows=[5], insert_rowcount=5)
    loader(conn).run(TableLoad("postgres", "POSTGRES_PRODUCTS", None), parquet_extract(5))
    assert conn.sql("DELETE") == ["DELETE FROM RAW.POSTGRES_PRODUCTS"]


def test_empty_window_still_deletes_so_vanished_rows_disappear():
    conn = FakeConnection(delete_rowcount=3)
    result = loader(conn).run(TableLoad("helpdesk", "HELPDESK_TICKETS", WINDOW), parquet_extract(0))
    assert conn.verbs() == ["ALTER", "INSERT", "BEGIN", "DELETE", "UPDATE", "COMMIT"]
    assert (result.rows_loaded, result.rows_deleted) == (0, 3)


def test_copy_count_mismatch_fails_before_touching_the_raw_table():
    conn = FakeConnection(copy_rows=[41], insert_rowcount=41)
    with pytest.raises(LoadError, match="COPY loaded 41 rows"):
        loader(conn).run(TableLoad("postgres", "POSTGRES_ORDERS", WINDOW), parquet_extract(42))
    assert "BEGIN" not in conn.verbs() and "DELETE" not in conn.verbs()
    assert "status = 'failed'" in conn.sql("UPDATE")[-1]


def test_insert_count_mismatch_rolls_back():
    conn = FakeConnection(copy_rows=[42], insert_rowcount=41)
    with pytest.raises(LoadError, match="inserted 41 rows"):
        loader(conn).run(TableLoad("postgres", "POSTGRES_ORDERS", WINDOW), parquet_extract(42))
    verbs = conn.verbs()
    assert "ROLLBACK" in verbs and "COMMIT" not in verbs
    assert verbs.index("ROLLBACK") < verbs.index("DROP")
    assert "status = 'failed'" in conn.sql("UPDATE")[-1]


def test_extraction_failure_is_logged_as_failed():
    def boom(load_id, workdir):
        raise ConnectionError("source down")

    conn = FakeConnection()
    with pytest.raises(ConnectionError):
        loader(conn).run(TableLoad("helpdesk", "HELPDESK_TICKETS", WINDOW), boom)
    [(sql, params)] = [(s, p) for s, p in conn.statements if "status = 'failed'" in s]
    assert params["error"] == "ConnectionError: source down"


def test_failed_put_aborts_the_load():
    conn = FakeConnection(copy_rows=[1], put_status="SKIPPED")
    with pytest.raises(LoadError, match="PUT"):
        loader(conn).run(TableLoad("postgres", "POSTGRES_ORDERS", WINDOW), parquet_extract(1))
    assert "COPY" not in conn.verbs()


def test_copy_is_split_into_batches_of_at_most_1000_files():
    conn = FakeConnection(copy_rows=[1000, 500], insert_rowcount=1500)
    loader(conn).run(
        TableLoad("postgres", "POSTGRES_ORDERS", WINDOW), parquet_extract(1500, n_files=1500)
    )
    assert len(conn.sql("COPY")) == 2
    assert len(conn.sql("PUT")) == 1500


def test_csv_copy_maps_columns_by_position_and_derives_window_key_from_path(tmp_path):
    f = tmp_path / "ad_spend_2017-05-02.csv"
    f.write_text("date,channel\n2017-05-02,display\n")

    def fn(load_id, workdir):
        return Extract(
            "csv",
            "marketing/ad_spend",
            [Upload(f, "dt=2017-05-02/ad_spend_2017-05-02.csv")],
            rows=1,
            csv_columns=("date", "channel"),
        )

    conn = FakeConnection(copy_rows=[1], insert_rowcount=1)
    loader(conn).run(TableLoad("marketing", "MARKETING_AD_SPEND", WINDOW), fn)
    [copy] = conn.sql("COPY")
    assert "(DATE, CHANNEL, _SOURCE_FILE)" in copy
    assert "SELECT $1, $2, METADATA$FILENAME FROM @RAW.LANDING/marketing/ad_spend/" in copy
    assert "FILES = ('dt=2017-05-02/ad_spend_2017-05-02.csv')" in copy
    [put] = conn.sql("PUT")
    assert put.endswith(
        "'@RAW.LANDING/marketing/ad_spend/dt=2017-05-02/' AUTO_COMPRESS = FALSE OVERWRITE = TRUE"
    )
    assert any("_WINDOW_KEY = TO_DATE(REGEXP_SUBSTR(_SOURCE_FILE" in s for s in conn.sql("UPDATE"))


def test_query_tag_names_source_table_and_window():
    conn = FakeConnection(copy_rows=[1], insert_rowcount=1)
    loader(conn).run(TableLoad("postgres", "POSTGRES_ORDERS", WINDOW), parquet_extract(1))
    _, params = conn.statements[0]
    assert params["tag"] == "c360:ingest:postgres:POSTGRES_ORDERS:2017-05-01..2017-06-01"


@pytest.mark.parametrize("bad", ["orders; DROP TABLE x", "a-b", "1abc", ""])
def test_identifiers_are_validated(bad):
    with pytest.raises(ValueError):
        ident(bad)


@pytest.mark.parametrize("bad", ["../secrets", "a b", "x'y"])
def test_stage_paths_are_validated(bad):
    with pytest.raises(ValueError):
        stage_path(bad)
