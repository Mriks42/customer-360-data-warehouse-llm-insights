"""Command line for Phase 2 ingestion, also what the Airflow DAG runs (Phase 5).

    python -m ingestion.cli whoami                      # check the Snowflake login
    python -m ingestion.cli init [--recreate]           # create stage, file formats, raw tables
    python -m ingestion.cli load --source all           # everything, full simulated history
    python -m ingestion.cli load --source helpdesk --start 2017-11-01 --end 2017-12-01 --chunk day
    python -m ingestion.cli load --source usage_features   # Spark output (Phase 3)
    python -m ingestion.cli init --target duckdb --recreate   # local copy of RAW for dbt (Phase 4)
    python -m ingestion.cli load --target duckdb --source all --chunk all
    python -m ingestion.cli load --target duckdb --source all --salesforce-standin   # CI

The Airflow DAG (Phase 5) runs `load` once per source and business day, with --chunk day.
`--salesforce-standin` reads contacts from the generated CSV instead of the org
(ingestion/salesforce_standin.py): CI has no org credentials.

Incremental sources are loaded window by window (`--chunk`: day, month or all); full-reload
sources (Postgres reference tables, Salesforce) load once per run regardless of the window.

`usage_features` is Spark's output, not a source system: it's loaded after the Spark job, so
`--source all` leaves it out. Its windows are São Paulo days, and its default window is the
history in São Paulo days, which starts the evening before the UTC history does.

`--target duckdb` runs the same extractors into a local DuckDB file (ingestion/duckdb_io.py)
instead of Snowflake, so dbt can develop and test on the same raw tables for free. Raw usage
logs are skipped there: they're files, and dbt reads Spark's output instead.
"""

from __future__ import annotations

import argparse
import logging
import sys
from collections.abc import Callable, Sequence
from functools import partial
from pathlib import Path
from typing import Any

from generators.config import default_paths
from ingestion import (
    duckdb_io,
    fx,
    helpdesk,
    marketing,
    postgres,
    salesforce,
    usage_features,
    usage_logs,
)
from ingestion.config import HelpdeskSettings, SalesforceSettings, SnowflakeSettings
from ingestion.ddl import DDL_PATH
from ingestion.snowflake_io import (
    Loader,
    LoadResult,
    RawLoader,
    TableLoad,
    connect,
    execute_script,
    quiet_library_logs,
)
from ingestion.windows import Chunk, Window, parse_date, simulated_history
from spark.paths import default_spark_paths
from spark.read_plan import simulated_history as usage_history

log = logging.getLogger("ingestion")
SOURCES = ("postgres", "helpdesk", "marketing", "usage_logs", "fx", "salesforce")
DERIVED = ("usage_features",)  # built by the Spark job from usage_logs; not part of "all"
TARGETS = ("snowflake", "duckdb")
FILE_ONLY = ("usage_logs",)  # stage files, never a table: nothing to load into DuckDB


def _marketing_extract(
    marketing_dir: Path, table: str, window: Window, load_id: str, workdir: Path
):
    return marketing.extract(marketing_dir, table, window)


def load_postgres(loader: Loader, window: Window, chunk: Chunk) -> list[LoadResult]:
    from sources.postgres.load_olist import connect as pg_connect

    results = []
    with pg_connect() as conn:
        for t in postgres.PG_TABLES:
            if t.incremental:
                for w in window.chunks(chunk):
                    job = TableLoad(postgres.SOURCE, t.raw_table, w)
                    results.append(loader.run(job, partial(postgres.extract, conn, t, w)))
            else:
                job = TableLoad(postgres.SOURCE, t.raw_table, None)
                results.append(loader.run(job, partial(postgres.extract, conn, t, None)))
    return results


def load_helpdesk(loader: Loader, window: Window, chunk: Chunk) -> list[LoadResult]:
    s = HelpdeskSettings.from_env()
    client = helpdesk.HelpdeskClient.from_settings(s.url, s.token)
    return [
        loader.run(
            TableLoad(helpdesk.SOURCE, helpdesk.RAW_TABLE, w), partial(helpdesk.extract, client, w)
        )
        for w in window.chunks(chunk)
    ]


def load_marketing(loader: Loader, window: Window, chunk: Chunk) -> list[LoadResult]:
    root = default_paths().marketing
    return [
        loader.run(
            TableLoad(marketing.SOURCE, marketing.raw_table(table), w),
            partial(_marketing_extract, root, table, w),
        )
        for table in marketing.TABLES
        for w in window.chunks(chunk)
    ]


def load_usage_logs(loader: RawLoader, window: Window, chunk: Chunk) -> list[LoadResult]:
    """Snowflake only: raw usage logs are stage files, never a table."""
    root = default_paths().usage_logs
    results = []
    for w in window.chunks(chunk):
        uploads, folders = usage_logs.plan_uploads(root, w)
        job = TableLoad(usage_logs.SOURCE, usage_logs.TABLE_LABEL, w)
        results.append(loader.replace_stage_files(job, usage_logs.STAGE_ROOT, uploads, folders))
    return results


def load_fx(loader: Loader, window: Window, chunk: Chunk) -> list[LoadResult]:
    getter = fx.default_getter()
    return [
        loader.run(TableLoad(fx.SOURCE, fx.RAW_TABLE, w), partial(fx.extract, getter, w))
        for w in window.chunks(chunk)
    ]


def load_salesforce(
    loader: Loader, window: Window, chunk: Chunk, *, standin: bool = False
) -> list[LoadResult]:
    if standin:  # CI: no org, no secrets (see ingestion/salesforce_standin.py)
        from ingestion.salesforce_standin import CsvSalesforce

        log.warning("Salesforce STAND-IN: contacts from the generated CSV, not the org")
        sf = CsvSalesforce.from_generated()
    else:
        sf = salesforce.connect(SalesforceSettings.from_env())
    job = TableLoad(salesforce.SOURCE, salesforce.RAW_TABLE, None)
    return [loader.run(job, partial(salesforce.extract, sf))]


def load_usage_features(loader: Loader, window: Window, chunk: Chunk) -> list[LoadResult]:
    return usage_features.load(loader, default_spark_paths(), window, chunk)


LOADERS: dict[str, Callable[[Loader, Window, Chunk], list[LoadResult]]] = {
    "postgres": load_postgres,
    "helpdesk": load_helpdesk,
    "marketing": load_marketing,
    "usage_logs": load_usage_logs,
    "fx": load_fx,
    "salesforce": load_salesforce,
    "usage_features": load_usage_features,
}


def default_window(source: str) -> Window:
    """The whole history in the source's own clock: São Paulo days for Spark's output, the
    simulated UTC history otherwise."""
    return usage_history().local_days() if source in DERIVED else simulated_history()


def load_source(loader: Loader, source: str, window: Window, chunk: Chunk) -> list[LoadResult]:
    return LOADERS[source](loader, window, chunk)


def init_raw(conn: Any, recreate: bool = False) -> None:
    sql = DDL_PATH.read_text()
    if recreate:  # tables only: the stage (and its files) is never replaced
        sql = sql.replace("CREATE TABLE IF NOT EXISTS", "CREATE OR REPLACE TABLE")
    execute_script(conn, sql)


def whoami(conn: Any) -> tuple:
    cur = conn.cursor()
    cur.execute(
        "SELECT CURRENT_ACCOUNT(), CURRENT_USER(), CURRENT_ROLE(), CURRENT_WAREHOUSE(), "
        "CURRENT_DATABASE(), CURRENT_SCHEMA()"
    )
    return cur.fetchone()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="python -m ingestion.cli", description=__doc__.split("\n")[0]
    )
    sub = parser.add_subparsers(dest="cmd", required=True)
    sub.add_parser("whoami", help="check the Snowflake key-pair login")
    p_init = sub.add_parser("init", help="create the stage, file formats and raw tables")
    p_init.add_argument("--recreate", action="store_true", help="replace raw tables (data is lost)")
    p_load = sub.add_parser("load", help="load one source, or all")
    p_load.add_argument("--source", choices=[*SOURCES, *DERIVED, "all"], required=True)
    p_load.add_argument("--start", type=parse_date, help="default: start of the history")
    p_load.add_argument("--end", type=parse_date, help="exclusive; default: end of the history")
    p_load.add_argument("--chunk", choices=["day", "month", "all"], default="month")
    p_load.add_argument(
        "--salesforce-standin",
        action="store_true",
        help="CI only: read contacts from the generated CSV instead of the Salesforce org",
    )
    for p in (p_init, p_load):
        p.add_argument("--target", choices=TARGETS, default="snowflake")
    args = parser.parse_args(argv)

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s", datefmt="%H:%M:%S")
    quiet_library_logs()
    if getattr(args, "target", "snowflake") == "duckdb":
        return _main_duckdb(args)
    with connect(SnowflakeSettings.from_env()) as conn:
        if args.cmd == "whoami":
            account, user, role, wh, db, schema = whoami(conn)
            print(f"account={account} user={user} role={role} warehouse={wh}")
            print(f"database={db} schema={schema}")
            return 0
        if args.cmd == "init":
            init_raw(conn, args.recreate)
            print(f"Applied {DDL_PATH.name} (recreate={args.recreate})")
            return 0
        sources = SOURCES if args.source == "all" else (args.source,)
        _load_all(RawLoader(conn), sources, args)
    return 0


def _main_duckdb(args: argparse.Namespace) -> int:
    path = duckdb_io.default_path()
    conn = duckdb_io.connect(path)
    try:
        loader = duckdb_io.DuckDBRawLoader(conn)
        if args.cmd == "init":
            loader.init(args.recreate)
            print(f"Created the raw tables in {path} (recreate={args.recreate})")
            return 0
        if args.source in FILE_ONLY:
            print(f"{args.source} are files, not a table: nothing to load into DuckDB.")
            return 1
        sources = (
            [s for s in SOURCES if s not in FILE_ONLY] if args.source == "all" else [args.source]
        )
        _load_all(loader, sources, args)
    finally:
        conn.close()
    return 0


def _load_all(loader: Loader, sources: Sequence[str], args: argparse.Namespace) -> None:
    results: list[LoadResult] = []
    for source in sources:
        default = default_window(source)
        window = Window(args.start or default.start, args.end or default.end)
        log.info("=== %s %s", source, window)
        if source == "salesforce" and getattr(args, "salesforce_standin", False):
            results += load_salesforce(loader, window, args.chunk, standin=True)
        else:
            results += load_source(loader, source, window, args.chunk)
    rows = sum(r.rows_loaded for r in results)
    files = sum(r.files for r in results)
    print(f"Done: {len(results)} loads, {rows:,} rows, {files:,} files read.")


if __name__ == "__main__":
    sys.exit(main())
