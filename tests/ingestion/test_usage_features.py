"""Loading Spark's Parquet output with the Phase 2 pattern. Real Parquet files (pyarrow), a
fake Snowflake connection; no Spark and no account needed."""

from __future__ import annotations

from datetime import date
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from ingestion import cli, ddl, usage_features
from ingestion.snowflake_io import RawLoader
from ingestion.usage_features import SparkOutputError
from ingestion.windows import Window, simulated_history
from spark.paths import SparkPaths
from tests.ingestion.fakes import FakeConnection

SESSION_COLS = [*ddl.data_columns("USAGE_SESSIONS"), "_window_key"]
DAILY_COLS = list(ddl.data_columns("USAGE_CUSTOMER_DAILY"))
TWO_DAYS = Window(date(2017, 5, 10), date(2017, 5, 12))


def write(path: Path, columns: list[str], n_rows: int) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.table({c: [str(i) for i in range(n_rows)] for c in columns}), path)
    return path


@pytest.fixture
def paths(tmp_path: Path) -> SparkPaths:
    p = SparkPaths(usage_logs=tmp_path / "unused", output=tmp_path / "spark")
    write(p.session_day(date(2017, 5, 10)) / "part-0.parquet", SESSION_COLS, 2)
    write(p.session_day(date(2017, 5, 11)) / "part-0.parquet", SESSION_COLS, 3)
    p.session_day(date(2017, 5, 12)).mkdir()  # processed, no sessions
    write(p.daily / "part-0.parquet", DAILY_COLS, 4)
    write(p.daily / "part-1.parquet", DAILY_COLS, 1)
    return p


def test_sessions_extract_takes_the_window_days_and_counts_rows_from_the_footers(paths, tmp_path):
    ext = usage_features.sessions_extract(paths, TWO_DAYS, "abc123", tmp_path)
    assert ext.file_format == "parquet" and ext.rows == 5
    assert ext.stage_root == "extracts/usage_features/usage_sessions/abc123"
    assert [u.stage_path for u in ext.uploads] == [
        "dt=2017-05-10/part-0.parquet",
        "dt=2017-05-11/part-0.parquet",
    ]


def test_a_processed_day_without_sessions_loads_zero_rows(paths, tmp_path):
    ext = usage_features.sessions_extract(
        paths, Window(date(2017, 5, 12), date(2017, 5, 13)), "x", tmp_path
    )
    assert (ext.rows, ext.uploads) == (0, [])


def test_a_day_spark_never_built_fails(paths, tmp_path):
    with pytest.raises(SparkOutputError, match="2017-05-13"):
        usage_features.sessions_extract(
            paths, Window(date(2017, 5, 12), date(2017, 5, 14)), "x", tmp_path
        )


def test_files_that_break_the_column_contract_fail_before_upload(paths, tmp_path):
    write(paths.session_day(date(2017, 5, 10)) / "part-9.parquet", SESSION_COLS[:-1], 1)
    with pytest.raises(SparkOutputError, match="contract"):
        usage_features.sessions_extract(paths, TWO_DAYS, "x", tmp_path)


def test_daily_extract_takes_every_file(paths, tmp_path):
    ext = usage_features.daily_extract(paths, "x", tmp_path)
    assert ext.rows == 5 and len(ext.uploads) == 2


def test_load_replaces_session_windows_then_reloads_the_daily_table_in_full(paths):
    conn = FakeConnection(copy_rows=[2, 3, 5], insert_rowcounts=[2, 3, 5])
    loader = RawLoader(conn, upload_threads=1)
    results = usage_features.load(loader, paths, TWO_DAYS, "day")

    assert [(r.table, r.rows_loaded) for r in results] == [
        ("USAGE_SESSIONS", 2),
        ("USAGE_SESSIONS", 3),
        ("USAGE_CUSTOMER_DAILY", 5),
    ]
    deletes = conn.sql("DELETE")
    window_delete = (
        "DELETE FROM RAW.USAGE_SESSIONS WHERE _WINDOW_KEY >= %(start)s AND _WINDOW_KEY < %(end)s"
    )
    assert deletes[:2] == [window_delete, window_delete]
    assert deletes[2] == "DELETE FROM RAW.USAGE_CUSTOMER_DAILY"  # full reload: no WHERE
    windows = [p for s, p in conn.statements if s.startswith("DELETE FROM RAW.USAGE_SESSIONS")]
    assert [(p["start"], p["end"]) for p in windows] == [
        (date(2017, 5, 10), date(2017, 5, 11)),
        (date(2017, 5, 11), date(2017, 5, 12)),
    ]


def test_cli_usage_features_default_window_is_the_sao_paulo_history():
    assert cli.default_window("usage_features") == Window(date(2016, 8, 31), date(2018, 11, 1))
    assert cli.default_window("postgres") == simulated_history()
    # Spark's output isn't a source system: `--source all` and check_ingestion skip it.
    assert "usage_features" not in cli.SOURCES and "usage_features" in cli.LOADERS
