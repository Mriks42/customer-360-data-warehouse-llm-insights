"""DuckDB side of ingestion: the same RAW tables as Snowflake, in a local file, for dbt.

dbt has two targets: Snowflake (the warehouse) and DuckDB (local development and CI). For
the same models to run on both, both must see the same raw tables. This module gives
DuckDB exactly that, by reusing the Phase 2 pipeline:

    extract window ──► local files (same extractors, unchanged)
        ──► read_parquet / read_json / read_csv ──► BEGIN; DELETE window; INSERT; log; COMMIT

Only the last step differs from Snowflake. DuckDB reads the extract files directly, so
there's no stage, PUT or COPY; everything else is the Snowflake loader's pattern: replace
by the data's own window key, check rows loaded = rows extracted before COMMIT, and record
every load in RAW.LOAD_LOG. `DuckDBRawLoader.run` has the same signature as
`RawLoader.run`, so ingestion/cli.py drives both with the same code.

Tables come from sql/raw_tables.sql (the contract), with Snowflake types mapped to DuckDB
types (`duckdb_type`). Raw usage logs are skipped: they're files, never a table, and dbt
reads Spark's output (USAGE_SESSIONS, USAGE_CUSTOMER_DAILY) instead.

The session time zone is pinned to UTC. DuckDB otherwise shows TIMESTAMPTZ values, and
casts them to dates, in the laptop's zone.
"""

from __future__ import annotations

import logging
import os
import re
import tempfile
import time
import uuid
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import duckdb

from generators.config import REPO_ROOT
from ingestion import ddl
from ingestion.snowflake_io import (
    LOAD_LOG,
    Extract,
    ExtractFn,
    LoadError,
    LoadResult,
    TableLoad,
    ident,
)

log = logging.getLogger(__name__)

DEFAULT_PATH = REPO_ROOT / "data" / "duckdb" / "customer_360.duckdb"
_NUMBER = re.compile(r"NUMBER\((\d+), (\d+)\)")
_VARCHAR = re.compile(r"VARCHAR(\(\d+\))?")
_DT_FROM_PATH = r"dt=([0-9]{4}-[0-9]{2}-[0-9]{2})"  # same rule as the Snowflake loader

_SIMPLE_TYPES = {
    "NUMBER": "BIGINT",  # Snowflake's bare NUMBER is NUMBER(38, 0)
    "FLOAT": "DOUBLE",
    "DATE": "DATE",
    "BOOLEAN": "BOOLEAN",
    "TIMESTAMP_NTZ": "TIMESTAMP",  # wall-clock time, no zone (Olist's São Paulo times)
    "TIMESTAMP_TZ": "TIMESTAMPTZ",  # an instant
    # Semi-structured: DuckDB's JSON type keeps the original document, like VARIANT.
    "VARIANT": "JSON",
    "ARRAY": "JSON",
}


def duckdb_type(snowflake_type: str) -> str:
    """Map a type used in raw_tables.sql to its DuckDB equivalent.

    NUMBER(p, 0) becomes BIGINT, not DECIMAL(38, 0): every such column is an id, a count or
    a size, far inside 64 bits, and BIGINT is DuckDB's natural integer.
    """
    t = snowflake_type.upper().strip()
    if t in _SIMPLE_TYPES:
        return _SIMPLE_TYPES[t]
    if _VARCHAR.fullmatch(t):
        return "VARCHAR"  # lengths are a Snowflake detail; DuckDB strings are unbounded
    if m := _NUMBER.fullmatch(t):
        precision, scale = int(m[1]), int(m[2])
        return "BIGINT" if scale == 0 else f"DECIMAL({precision}, {scale})"
    raise ValueError(f"no DuckDB mapping for Snowflake type {snowflake_type}")


def create_table_sql(schema: str, table: str, replace: bool = False) -> str:
    cols = ",\n    ".join(f"{ident(c)} {duckdb_type(t)}" for c, t in ddl.columns(table))
    verb = "CREATE OR REPLACE TABLE" if replace else "CREATE TABLE IF NOT EXISTS"
    return f"{verb} {ident(schema)}.{ident(table)} (\n    {cols}\n)"


def default_path() -> Path:
    """DUCKDB_PATH from the environment (the Makefile sets it), else data/duckdb/."""
    return Path(os.environ.get("DUCKDB_PATH") or DEFAULT_PATH).expanduser()


def connect(path: Path | str | None = None) -> duckdb.DuckDBPyConnection:
    target = Path(path) if path is not None else default_path()
    if str(target) != ":memory:":
        target.parent.mkdir(parents=True, exist_ok=True)
    conn = duckdb.connect(str(target))
    conn.execute("SET TimeZone = 'UTC'")
    return conn


@dataclass
class DuckDBRawLoader:
    conn: Any  # duckdb.DuckDBPyConnection
    schema: str = "RAW"
    clock: Callable[[], float] = time.monotonic
    _new_id: Callable[[], str] = field(default=lambda: uuid.uuid4().hex)

    def _q(self, name: str) -> str:
        return f"{ident(self.schema)}.{ident(name)}"

    def init(self, recreate: bool = False) -> None:
        """Create the schema and every raw table. recreate=True replaces the tables."""
        self.conn.execute(f"CREATE SCHEMA IF NOT EXISTS {ident(self.schema)}")
        for table in ddl.raw_tables():
            self.conn.execute(create_table_sql(self.schema, table, replace=recreate))

    # ---- the load (same steps and checks as RawLoader.run) ---------------------------

    def run(self, job: TableLoad, extract_fn: ExtractFn) -> LoadResult:
        load_id, started = self._new_id(), self.clock()
        self._log_start(load_id, job)
        try:
            with tempfile.TemporaryDirectory(prefix=f"c360_{job.table.lower()}_") as tmp:
                extract = extract_fn(load_id, Path(tmp))
                loaded, deleted = self._replace(load_id, job, extract)
                nbytes = extract.bytes  # before the temp directory disappears
        except BaseException as exc:
            self._log_failed(load_id, exc)
            raise
        result = LoadResult(
            load_id,
            job.source,
            job.table,
            job.window,
            rows_extracted=extract.rows,
            rows_loaded=loaded,
            rows_deleted=deleted,
            files=len(extract.uploads),
            bytes=nbytes,
            seconds=self.clock() - started,
        )
        log.info(result.summary())
        return result

    def _replace(self, load_id: str, job: TableLoad, extract: Extract) -> tuple[int, int]:
        if not extract.rows and extract.uploads:
            raise LoadError("extract reports 0 rows but has files")
        target = self._q(job.table)
        self.conn.execute("BEGIN TRANSACTION")
        try:
            where, params = "", {}
            if job.window is not None:
                where = " WHERE _WINDOW_KEY >= $start AND _WINDOW_KEY < $end"
                params = {"start": job.window.start, "end": job.window.end}
            deleted = self._count(f"DELETE FROM {target}{where}", params)
            inserted = 0
            if extract.rows:
                select, select_params = self._select_from_files(job.table, extract, load_id)
                inserted = self._count(f"INSERT INTO {target} {select}", select_params)
            if inserted != extract.rows:
                raise LoadError(f"{job.table}: inserted {inserted} rows, extracted {extract.rows}")
            self.conn.execute(
                f"UPDATE {self._q(LOAD_LOG)} SET status = 'succeeded', "
                "rows_extracted = $extracted, rows_loaded = $loaded, rows_deleted = $deleted, "
                "files = $files, bytes = $bytes, finished_at = current_timestamp "
                "WHERE load_id = $load_id",
                {
                    "load_id": load_id,
                    "extracted": extract.rows,
                    "loaded": inserted,
                    "deleted": deleted,
                    "files": len(extract.uploads),
                    "bytes": extract.bytes,
                },
            )
            self.conn.execute("COMMIT")
        except BaseException:
            self.conn.execute("ROLLBACK")
            raise
        return inserted, deleted

    def _count(self, sql: str, params: dict) -> int:
        """Run a DELETE or INSERT and return the number of rows it touched."""
        row = self.conn.execute(sql, params).fetchone()
        return int(row[0]) if row else 0

    def _select_from_files(self, table: str, extract: Extract, load_id: str) -> tuple[str, dict]:
        """A SELECT producing every raw column, in DDL order, from the extract's files.

        Matches columns by name, like Snowflake's COPY ... MATCH_BY_COLUMN_NAME (Parquet,
        JSON) or by position (CSV, whose header the extractor has already checked).
        """
        files = [u.local.resolve().as_posix() for u in extract.uploads]
        params: dict[str, Any] = {"files": files, "load_id": load_id}
        fmt = extract.file_format
        if fmt == "parquet":
            source = "read_parquet($files)"
            present = {
                r[0].lower()
                for r in self.conn.execute(
                    "DESCRIBE SELECT * FROM read_parquet($files)", {"files": files}
                ).fetchall()
            }
        elif fmt == "json":
            # Explicit column types: auto-detection would turn a payload into a STRUCT and
            # add every key seen in any record, as NULL, to every other record.
            spec = {
                c.lower(): duckdb_type(t)
                for c, t in ddl.columns(table)
                if not c.startswith("_") or c == "_WINDOW_KEY"
            }
            params["columns"] = spec
            source = "read_json($files, format = 'newline_delimited', columns = $columns)"
            present = set(spec)
        elif fmt == "csv":
            if not extract.csv_columns:
                raise ValueError("CSV extracts must declare csv_columns")
            # _SOURCE_FILE holds the stage path, exactly as the Snowflake loader records it.
            params["stage_paths"] = [
                f"{extract.stage_root}/{u.stage_path}" for u in extract.uploads
            ]
            source = (
                "read_csv($files, header = true, all_varchar = true, filename = true) AS f "
                "JOIN (SELECT UNNEST($files) AS local_path, UNNEST($stage_paths) AS stage_path) "
                "AS m ON f.filename = m.local_path"
            )
            present = set(extract.csv_columns)
        else:
            raise ValueError(f"unknown file format {fmt}")

        exprs = []
        for col, typ in ddl.columns(table):
            name, dtype = col.lower(), duckdb_type(typ)
            if col == "_LOAD_ID":
                exprs.append("$load_id")
            elif col == "_LOADED_AT":
                exprs.append("current_timestamp")
            elif col == "_SOURCE_FILE" and fmt == "csv":
                exprs.append("m.stage_path")
            elif col == "_WINDOW_KEY" and fmt == "csv":
                exprs.append(f"CAST(regexp_extract(m.stage_path, '{_DT_FROM_PATH}', 1) AS DATE)")
            elif name in present:
                exprs.append(f'CAST("{ident(name)}" AS {dtype})')  # quoted: e.g. "date"
            elif col.startswith("_"):
                exprs.append(f"CAST(NULL AS {dtype})")
            else:
                raise LoadError(f"{table}: column {col} is missing from the extract files")
        return f"SELECT {', '.join(exprs)} FROM {source}", params

    # ---- load log --------------------------------------------------------------------

    def _log_start(self, load_id: str, job: TableLoad) -> None:
        self.conn.execute(
            f"INSERT INTO {self._q(LOAD_LOG)} (load_id, source, table_name, window_start, "
            "window_end, status, started_at) VALUES ($load_id, $source, $table, $start, $end, "
            "'running', current_timestamp)",
            {
                "load_id": load_id,
                "source": job.source,
                "table": job.table,
                "start": job.window.start if job.window else None,
                "end": job.window.end if job.window else None,
            },
        )

    def _log_failed(self, load_id: str, error: BaseException) -> None:
        try:
            self.conn.execute(
                f"UPDATE {self._q(LOAD_LOG)} SET status = 'failed', error = $error, "
                "finished_at = current_timestamp WHERE load_id = $load_id",
                {"load_id": load_id, "error": f"{type(error).__name__}: {error}"[:4000]},
            )
        except Exception as log_exc:
            log.error("could not record failure of load %s: %s", load_id, log_exc)
