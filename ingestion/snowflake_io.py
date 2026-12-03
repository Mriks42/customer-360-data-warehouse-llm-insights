"""Snowflake side of ingestion: one load pattern shared by every source.

    extract window ──► local files ──PUT──► @RAW.LANDING ──COPY INTO──► temporary table
        ──► check rows ──► BEGIN; DELETE window from raw; INSERT from temp; log; COMMIT

Why this shape (each point is an interview answer):

- **Replace by the data's own timestamp.** Windowed raw tables carry `_WINDOW_KEY`, the
  source value the window filters on (e.g. orders.updated_at). DELETE removes exactly the
  raw rows whose key falls in [start, end); the extract holds exactly the source rows in
  that range. Re-running any window, with any chunk size, gives the same table.
- **DELETE + INSERT in one transaction, not MERGE.** MERGE needs a unique key and some raw
  tables have none (Olist review ids repeat). Readers see the old slice or the new one,
  never half. Full-reload tables use the same code with no WHERE clause.
- **A fresh temporary table per load.** COPY remembers files it already loaded into a
  table (for 64 days) and skips them. A new table has no such memory, so re-runs always
  load; idempotency comes from the window replace, not from COPY's bookkeeping.
- **Counts are checked before COMMIT.** Rows loaded must equal rows extracted, or the
  transaction rolls back and the load is marked failed.
- **RAW.LOAD_LOG** gets a 'running' row before extraction starts and its final status in
  the same transaction as the data, so the log and the table can't disagree.
"""

from __future__ import annotations

import logging
import re
import tempfile
import time
import uuid
from collections.abc import Callable, Iterable, Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from pathlib import Path, PurePosixPath
from typing import Any, Literal, Protocol

from ingestion.config import SnowflakeSettings
from ingestion.windows import Window

log = logging.getLogger(__name__)

FileFormat = Literal["parquet", "json", "csv"]
# Named file formats, created by sql/raw_tables.sql.
FILE_FORMAT_NAMES: dict[FileFormat, str] = {
    "parquet": "FF_PARQUET",
    "json": "FF_JSON",
    "csv": "FF_CSV",
}
MAX_FILES_PER_COPY = 1000  # Snowflake's limit for an explicit FILES = (...) list
LOAD_LOG = "LOAD_LOG"

_IDENT = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_STAGE_PATH = re.compile(r"^[A-Za-z0-9_=./-]+$")
# CSV exports carry their day in the path (dt=YYYY-MM-DD); that day is the window key.
_DT_FROM_PATH = r"dt=([0-9]{4}-[0-9]{2}-[0-9]{2})"


def ident(name: str) -> str:
    """Validate an identifier we interpolate into SQL. Values always go through binding."""
    if not _IDENT.match(name):
        raise ValueError(f"unsafe SQL identifier: {name!r}")
    return name.upper()


def stage_path(path: str) -> str:
    if not _STAGE_PATH.match(path) or ".." in path:
        raise ValueError(f"unsafe stage path: {path!r}")
    return path.strip("/")


# --------------------------------------------------------------------------------------
# What a source hands to the loader
# --------------------------------------------------------------------------------------


@dataclass(frozen=True)
class Upload:
    local: Path
    stage_path: str  # relative to Extract.stage_root, e.g. "dt=2017-03-29/x.csv"


@dataclass
class Extract:
    """One window of one raw table, written to local files and ready to load."""

    file_format: FileFormat
    stage_root: str  # e.g. "extracts/postgres/postgres_orders/<load_id>"
    uploads: list[Upload]
    rows: int  # rows across all files, counted by the extractor while writing
    # CSV only: the file's data columns in order (COPY maps CSV columns by position).
    csv_columns: tuple[str, ...] | None = None

    @property
    def bytes(self) -> int:
        return sum(u.local.stat().st_size for u in self.uploads)


@dataclass(frozen=True)
class TableLoad:
    source: str  # e.g. "postgres"
    table: str  # raw table, e.g. "POSTGRES_ORDERS"
    window: Window | None  # None = full reload: replace the whole table


ExtractFn = Callable[[str, Path], Extract]  # (load_id, workdir) -> Extract


class Loader(Protocol):
    """What the per-source load functions call. Two implementations: RawLoader (Snowflake,
    below) and DuckDBRawLoader (ingestion/duckdb_io.py, the local copy for dbt)."""

    def run(self, job: TableLoad, extract_fn: ExtractFn) -> LoadResult: ...


@dataclass
class LoadResult:
    load_id: str
    source: str
    table: str
    window: Window | None
    rows_extracted: int
    rows_loaded: int
    rows_deleted: int
    files: int
    bytes: int
    seconds: float

    def summary(self) -> str:
        scope = str(self.window) if self.window else "full reload"
        return (
            f"{self.table:<34} {scope:<26} extracted={self.rows_extracted:>9,} "
            f"loaded={self.rows_loaded:>9,} replaced={self.rows_deleted:>9,} "
            f"files={self.files:>4} {self.seconds:6.1f}s"
        )


class LoadError(RuntimeError):
    pass


# --------------------------------------------------------------------------------------
# Connection
# --------------------------------------------------------------------------------------


class Cursor(Protocol):  # the subset of the DB-API cursor we use (eases faking in tests)
    description: Any
    rowcount: int

    def execute(self, sql: str, params: Any = None) -> Any: ...
    def fetchall(self) -> list[tuple]: ...
    def fetchone(self) -> tuple | None: ...
    def close(self) -> Any: ...


class Connection(Protocol):
    def cursor(self) -> Cursor: ...


def connect(settings: SnowflakeSettings) -> Any:
    """Key-pair login as the service user. No password exists for this user at all."""
    import snowflake.connector

    return snowflake.connector.connect(
        account=settings.account,
        user=settings.user,
        role=settings.role,
        warehouse=settings.warehouse,
        database=settings.database,
        schema=settings.schema,
        authenticator="SNOWFLAKE_JWT",
        private_key_file=str(settings.private_key_path),
        private_key_password=settings.private_key_passphrase,
        application="c360_ingestion",
        # We never run async queries, so always log out on close.
        enable_server_session_keep_alive_auto_detection=False,
        # UTC sessions: CURRENT_TIMESTAMP and timestamp parsing never depend on a laptop's zone.
        session_parameters={"TIMEZONE": "UTC", "QUERY_TAG": "c360:ingestion"},
    )


def quiet_library_logs() -> None:
    """Keep our own INFO lines readable. The Snowflake driver probes AWS instance metadata on
    every connect and logs a WARNING when it isn't on AWS (a laptop never is), and httpx
    logs every request at INFO. Real warnings and errors still show."""
    logging.getLogger("snowflake").setLevel(logging.WARNING)
    logging.getLogger("snowflake.connector._core").setLevel(logging.ERROR)
    logging.getLogger("httpx").setLevel(logging.WARNING)


def execute_script(conn: Any, sql_text: str) -> None:
    """Run a multi-statement SQL file (used for sql/raw_tables.sql)."""
    for cur in conn.execute_string(sql_text):
        cur.close()


# --------------------------------------------------------------------------------------
# The loader
# --------------------------------------------------------------------------------------


@dataclass
class RawLoader:
    conn: Connection
    schema: str = "RAW"
    stage: str = "LANDING"
    upload_threads: int = 8
    clock: Callable[[], float] = time.monotonic
    _new_id: Callable[[], str] = field(default=lambda: uuid.uuid4().hex)

    # ---- helpers ---------------------------------------------------------------------

    def _q(self, name: str) -> str:
        return f"{ident(self.schema)}.{ident(name)}"

    def _stage(self, path: str = "", quoted: bool = False) -> str:
        """Stage location. PUT/REMOVE/LIST quote it, because partition folders contain '='
        (dt=2017-05-02); COPY roots never do (their dt= parts go in the quoted FILES list)."""
        base = f"@{ident(self.schema)}.{ident(self.stage)}"
        loc = f"{base}/{stage_path(path)}/" if path else f"{base}/"
        return f"'{loc}'" if quoted else loc

    def _exec(self, sql: str, params: Any = None) -> Cursor:
        cur = self.conn.cursor()
        cur.execute(sql, params)
        return cur

    # ---- stage operations ------------------------------------------------------------

    def upload(self, stage_root: str, uploads: Sequence[Upload]) -> None:
        """PUT files to the stage, in parallel (PUT is network-bound, not warehouse-bound).

        Files are already compressed (Parquet, .gz) or tiny (CSV), so AUTO_COMPRESS is off
        and stage names equal local names. OVERWRITE makes a re-upload replace the file.
        """

        def put(u: Upload) -> None:
            target = PurePosixPath(stage_root) / u.stage_path
            if target.name != u.local.name:
                raise ValueError(f"stage file name must match local name: {u}")
            local = u.local.resolve().as_posix()
            if "'" in local:
                raise ValueError(f"unsupported character in path: {local}")
            cur = self._exec(
                f"PUT 'file://{local}' {self._stage(str(target.parent), quoted=True)} "
                "AUTO_COMPRESS = FALSE OVERWRITE = TRUE"
            )
            rows = cur.fetchall()
            cur.close()
            statuses = {r[6] for r in rows}  # columns: source, target, ..., status, message
            if statuses != {"UPLOADED"}:
                raise LoadError(f"PUT {u.local.name} failed: {rows}")

        if not uploads:
            return
        with ThreadPoolExecutor(max_workers=self.upload_threads) as pool:
            list(pool.map(put, uploads))

    def remove(self, path: str) -> None:
        self._exec(f"REMOVE {self._stage(path, quoted=True)}").close()

    def replace_stage_files(
        self, job: TableLoad, stage_root: str, uploads: Sequence[Upload], folders: Sequence[str]
    ) -> LoadResult:
        """Stage-only load (raw usage logs): empty each folder, then upload its files.

        The file equivalent of DELETE + INSERT by window. It isn't atomic like a
        transaction, but a re-run converges to the same files, and LOAD_LOG records it.
        """
        load_id, started = self._new_id(), self.clock()
        self._exec(
            "ALTER SESSION SET QUERY_TAG = %(tag)s",
            {"tag": f"c360:ingest:{job.source}:{job.window}"},
        ).close()
        self._log_start(load_id, job)
        try:
            with ThreadPoolExecutor(max_workers=self.upload_threads) as pool:
                list(pool.map(self.remove, folders))
            self.upload(stage_root, uploads)
            nbytes = sum(u.local.stat().st_size for u in uploads)
            self._exec(
                f"UPDATE {self._q(LOAD_LOG)} SET status = 'succeeded', files = %(files)s, "
                "bytes = %(bytes)s, finished_at = CURRENT_TIMESTAMP() WHERE load_id = %(load_id)s",
                {"load_id": load_id, "files": len(uploads), "bytes": nbytes},
            ).close()
        except BaseException as exc:
            self._log_failed(load_id, exc)
            raise
        result = LoadResult(
            load_id,
            job.source,
            job.table,
            job.window,
            0,
            0,
            0,
            len(uploads),
            nbytes,
            self.clock() - started,
        )
        log.info(result.summary())
        return result

    def list_stage(self, path: str) -> list[tuple[str, int]]:
        """(file name, size) for every file under a stage path."""
        cur = self._exec(f"LIST {self._stage(path, quoted=True)}")
        rows = [(r[0], int(r[1])) for r in cur.fetchall()]
        cur.close()
        return rows

    # ---- load log --------------------------------------------------------------------

    def _log_start(self, load_id: str, job: TableLoad) -> None:
        self._exec(
            f"INSERT INTO {self._q(LOAD_LOG)} (load_id, source, table_name, window_start, "
            "window_end, status, started_at) VALUES (%(load_id)s, %(source)s, %(table)s, "
            "%(start)s, %(end)s, 'running', CURRENT_TIMESTAMP())",
            {
                "load_id": load_id,
                "source": job.source,
                "table": job.table,
                "start": job.window.start if job.window else None,
                "end": job.window.end if job.window else None,
            },
        ).close()

    def _log_failed(self, load_id: str, error: BaseException) -> None:
        """Best effort: if Snowflake itself is down, keep the original error visible."""
        try:
            self._log_failed_unsafe(load_id, error)
        except Exception as log_exc:
            log.error("could not record failure of load %s: %s", load_id, log_exc)

    def _log_failed_unsafe(self, load_id: str, error: BaseException) -> None:
        self._exec(
            f"UPDATE {self._q(LOAD_LOG)} SET status = 'failed', error = %(error)s, "
            "finished_at = CURRENT_TIMESTAMP() WHERE load_id = %(load_id)s",
            {"load_id": load_id, "error": f"{type(error).__name__}: {error}"[:4000]},
        ).close()

    # ---- the load --------------------------------------------------------------------

    def run(self, job: TableLoad, extract_fn: ExtractFn) -> LoadResult:
        """Extract one window (or the whole table), load it, and record the outcome."""
        load_id, started = self._new_id(), self.clock()
        scope = f"{job.window.start}..{job.window.end}" if job.window else "full"
        self._exec(
            "ALTER SESSION SET QUERY_TAG = %(tag)s",
            {"tag": f"c360:ingest:{job.source}:{job.table}:{scope}"},
        ).close()
        self._log_start(load_id, job)
        try:
            with tempfile.TemporaryDirectory(prefix=f"c360_{job.table.lower()}_") as tmp:
                extract = extract_fn(load_id, Path(tmp))
                loaded, deleted = self._load(load_id, job, extract)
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

    def _load(self, load_id: str, job: TableLoad, extract: Extract) -> tuple[int, int]:
        target = self._q(job.table)
        tmp = self._q(f"TMP_{job.table}_{load_id[:8]}")
        if not extract.rows and extract.uploads:
            raise LoadError("extract reports 0 rows but has files")
        try:
            if extract.rows:
                self._stage_into_temp(load_id, target, tmp, extract)
            return self._replace(load_id, job, extract, target, tmp)
        finally:
            # Runs after COMMIT/ROLLBACK: DDL inside an open transaction would commit it.
            if extract.rows:
                self._exec(f"DROP TABLE IF EXISTS {tmp}").close()

    def _replace(
        self, load_id: str, job: TableLoad, extract: Extract, target: str, tmp: str
    ) -> tuple[int, int]:
        """The transaction: delete the window, insert the new rows, log success."""
        self._exec("BEGIN").close()
        try:
            where, params = "", {"load_id": load_id}
            if job.window is not None:
                where = " WHERE _WINDOW_KEY >= %(start)s AND _WINDOW_KEY < %(end)s"
                params |= {"start": job.window.start, "end": job.window.end}
            cur = self._exec(f"DELETE FROM {target}{where}", params)
            deleted = cur.rowcount
            cur.close()

            inserted = 0
            if extract.rows:
                cur = self._exec(f"INSERT INTO {target} SELECT * FROM {tmp}")
                inserted = cur.rowcount
                cur.close()
            if inserted != extract.rows:
                raise LoadError(f"{job.table}: inserted {inserted} rows, extracted {extract.rows}")

            self._exec(
                f"UPDATE {self._q(LOAD_LOG)} SET status = 'succeeded', "
                "rows_extracted = %(extracted)s, rows_loaded = %(loaded)s, "
                "rows_deleted = %(deleted)s, files = %(files)s, bytes = %(bytes)s, "
                "finished_at = CURRENT_TIMESTAMP() WHERE load_id = %(load_id)s",
                {
                    "load_id": load_id,
                    "extracted": extract.rows,
                    "loaded": inserted,
                    "deleted": deleted,
                    "files": len(extract.uploads),
                    "bytes": extract.bytes,
                },
            ).close()
            self._exec("COMMIT").close()
        except BaseException:
            self._exec("ROLLBACK").close()
            raise
        return inserted, deleted

    def _stage_into_temp(self, load_id: str, target: str, tmp: str, extract: Extract) -> None:
        """Upload the files and COPY them into a temporary copy of the raw table."""
        self._exec(f"CREATE TEMPORARY TABLE {tmp} LIKE {target}").close()
        self.upload(extract.stage_root, extract.uploads)

        fmt = f"{ident(self.schema)}.{FILE_FORMAT_NAMES[extract.file_format]}"
        source = self._stage(extract.stage_root)
        copied = 0
        for batch in _batches([u.stage_path for u in extract.uploads], MAX_FILES_PER_COPY):
            files = ", ".join(f"'{stage_path(p)}'" for p in batch)
            if extract.file_format == "csv":
                if not extract.csv_columns:
                    raise ValueError("CSV extracts must declare csv_columns")
                cols = [ident(c) for c in extract.csv_columns]
                positions = ", ".join(f"${i}" for i in range(1, len(cols) + 1))
                sql = (
                    f"COPY INTO {tmp} ({', '.join(cols)}, _SOURCE_FILE) "
                    f"FROM (SELECT {positions}, METADATA$FILENAME FROM {source}) "
                    f"FILES = ({files}) FILE_FORMAT = (FORMAT_NAME = '{fmt}') "
                    "ON_ERROR = ABORT_STATEMENT"
                )
            else:
                sql = (
                    f"COPY INTO {tmp} FROM {source} FILES = ({files}) "
                    f"FILE_FORMAT = (FORMAT_NAME = '{fmt}') "
                    "MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE ON_ERROR = ABORT_STATEMENT"
                )
            copied += _rows_loaded(self._exec(sql))
        if copied != extract.rows:
            raise LoadError(f"COPY loaded {copied} rows, extractor wrote {extract.rows}")

        window_key = (
            f", _WINDOW_KEY = TO_DATE(REGEXP_SUBSTR(_SOURCE_FILE, '{_DT_FROM_PATH}', 1, 1, 'e', 1))"
            if extract.file_format == "csv"
            else ""
        )
        self._exec(
            f"UPDATE {tmp} SET _LOAD_ID = %(load_id)s, _LOADED_AT = CURRENT_TIMESTAMP()"
            + window_key,
            {"load_id": load_id},
        ).close()


def _batches(items: Sequence[str], size: int) -> Iterable[Sequence[str]]:
    for i in range(0, len(items), size):
        yield items[i : i + size]


def _rows_loaded(cur: Cursor) -> int:
    """Sum rows_loaded over COPY's one-row-per-file result."""
    names = [d[0].lower() for d in cur.description]
    idx = names.index("rows_loaded")
    total = sum(int(r[idx]) for r in cur.fetchall())
    cur.close()
    return total


def extract_stage_root(source: str, table: str, load_id: str) -> str:
    """Stage folder for one load's extract files: unique per load, kept for audit/replay."""
    return f"extracts/{source}/{table.lower()}/{load_id}"
