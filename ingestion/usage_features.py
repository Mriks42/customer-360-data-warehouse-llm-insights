"""Spark's Parquet output (Phase 3) -> Snowflake RAW, with the Phase 2 load pattern unchanged.

- USAGE_SESSIONS: incremental. A window is a range of São Paulo days; its files are the
  local partitions usage_sessions/dt=<day>/. RawLoader.run uploads them to a stage folder of
  their own, COPYs them into a temporary table, then deletes the window's rows (by
  _WINDOW_KEY = ACTIVITY_DATE) and inserts the new ones in one transaction.
- USAGE_CUSTOMER_DAILY: full reload, because Spark rebuilds it in full every run (a login
  can re-attribute any earlier day; see spark/stitch.py).

Before anything is uploaded, every file's columns are checked against the raw DDL, and row
counts come from the Parquet footers, so "rows loaded = rows extracted" is checked against
what Spark actually wrote.

Run after the Spark job:  make load-usage
    (same as: python -m ingestion.cli load --source usage_features)
"""

from __future__ import annotations

from functools import partial
from pathlib import Path

import pyarrow.parquet as pq

from ingestion import ddl
from ingestion.snowflake_io import Extract, LoadResult, RawLoader, TableLoad, Upload
from ingestion.snowflake_io import extract_stage_root as stage_root
from ingestion.windows import Chunk, Window
from spark.paths import SparkPaths

SOURCE = "usage_features"
SESSIONS_TABLE = "USAGE_SESSIONS"
DAILY_TABLE = "USAGE_CUSTOMER_DAILY"


class SparkOutputError(RuntimeError):
    pass


def _expected_columns(table: str) -> list[str]:
    cols = list(ddl.data_columns(table))
    return cols + ["_window_key"] if ddl.has_window_key(table) else cols


def _checked_rows(path: Path, expected: list[str]) -> int:
    meta = pq.ParquetFile(path)
    names = meta.schema_arrow.names
    if names != expected:
        raise SparkOutputError(
            f"{path.name}: columns {names} don't match the raw table contract {expected}"
        )
    return meta.metadata.num_rows


def sessions_extract(paths: SparkPaths, window: Window, load_id: str, workdir: Path) -> Extract:
    """The window's session files, as written by the Spark job. Nothing is copied."""
    expected = _expected_columns(SESSIONS_TABLE)
    uploads, rows = [], 0
    for day in window.days():
        folder = paths.session_day(day)
        if not folder.is_dir():
            raise SparkOutputError(f"no sessions built for {day} ({folder}); run make spark-usage")
        for f in sorted(folder.glob("*.parquet")):  # none: a processed day without sessions
            rows += _checked_rows(f, expected)
            uploads.append(Upload(f, f"dt={day}/{f.name}"))
    return Extract("parquet", stage_root(SOURCE, SESSIONS_TABLE, load_id), uploads, rows)


def daily_extract(paths: SparkPaths, load_id: str, workdir: Path) -> Extract:
    if not paths.daily.is_dir():
        raise SparkOutputError(f"no daily table built ({paths.daily}); run make spark-usage")
    expected = _expected_columns(DAILY_TABLE)
    uploads, rows = [], 0
    for f in sorted(paths.daily.glob("*.parquet")):
        rows += _checked_rows(f, expected)
        uploads.append(Upload(f, f.name))
    return Extract("parquet", stage_root(SOURCE, DAILY_TABLE, load_id), uploads, rows)


def load(loader: RawLoader, paths: SparkPaths, window: Window, chunk: Chunk) -> list[LoadResult]:
    """Sessions for each chunk of the window, then the daily table in full."""
    results = [
        loader.run(TableLoad(SOURCE, SESSIONS_TABLE, w), partial(sessions_extract, paths, w))
        for w in window.chunks(chunk)
    ]
    job = TableLoad(SOURCE, DAILY_TABLE, None)
    results.append(loader.run(job, partial(daily_extract, paths)))
    return results
