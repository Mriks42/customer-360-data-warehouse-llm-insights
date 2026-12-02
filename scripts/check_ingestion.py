"""Phase 2 "done when": running every load twice gives identical row counts, and those counts
reconcile with the sources.

1. Load every source for the whole simulated history in month windows (how a backfill
   runs), then count every raw table and the usage-log files in the stage.
2. Load everything again, this time as one window for all history, and count again. The
   snapshots must be identical: re-running is safe, and chunk size doesn't change the
   result (both follow from deleting and re-inserting by the data's own timestamp).
3. Count the same window in each source system and compare: Postgres tables, the helpdesk
   API, the marketing CSV rows, the local usage-log files, the FX API, Salesforce.
4. Compare exact money sums and timestamp ranges for the Postgres fact tables, so types
   survived the trip (DECIMAL stays exact, timestamps aren't shifted).
5. Every load this script started must be 'succeeded' in RAW.LOAD_LOG.

Run:  uv run --env-file .env python -m scripts.check_ingestion [--sources postgres fx ...]
"""

from __future__ import annotations

import argparse
import logging
import sys
from datetime import datetime
from typing import Any

from generators.config import default_paths
from ingestion import ddl, fx, helpdesk, marketing, postgres, salesforce, usage_logs
from ingestion.cli import SOURCES, load_source
from ingestion.config import HelpdeskSettings, SalesforceSettings, SnowflakeSettings
from ingestion.snowflake_io import RawLoader, connect, quiet_library_logs
from ingestion.windows import Window, simulated_history

USAGE_KEY = "LANDING/usage_logs (files)"
TABLES_BY_SOURCE = {
    "postgres": [t.raw_table for t in postgres.PG_TABLES],
    "helpdesk": [helpdesk.RAW_TABLE],
    "marketing": [marketing.raw_table(t) for t in marketing.TABLES],
    "usage_logs": [USAGE_KEY],
    "fx": [fx.RAW_TABLE],
    "salesforce": [salesforce.RAW_TABLE],
}
# (raw table, Snowflake expression, Postgres expression): exact values that must match.
VALUE_CHECKS = [
    ("POSTGRES_ORDER_PAYMENTS", "SUM(PAYMENT_VALUE)", "SUM(payment_value)"),
    ("POSTGRES_ORDER_ITEMS", "SUM(PRICE)", "SUM(price)"),
    ("POSTGRES_ORDER_ITEMS", "SUM(FREIGHT_VALUE)", "SUM(freight_value)"),
    ("POSTGRES_ORDERS", "MIN(ORDER_PURCHASE_TIMESTAMP)", "MIN(order_purchase_timestamp)"),
    ("POSTGRES_ORDERS", "MAX(ORDER_DELIVERED_CUSTOMER_DATE)", "MAX(order_delivered_customer_date)"),
    (
        "POSTGRES_GEOLOCATION",
        "COUNT(DISTINCT GEOLOCATION_ZIP_CODE_PREFIX)",
        "COUNT(DISTINCT geolocation_zip_code_prefix)",
    ),
]


def scalar(conn: Any, sql: str, params: Any = None) -> Any:
    cur = conn.cursor()
    cur.execute(sql, params)
    value = cur.fetchone()[0]
    cur.close()
    return value


def snapshot(conn: Any, sources: list[str]) -> dict[str, int]:
    counts = {}
    for source in sources:
        for table in TABLES_BY_SOURCE[source]:
            if table == USAGE_KEY:
                counts[table] = len(RawLoader(conn).list_stage(usage_logs.STAGE_ROOT))
            else:
                counts[table] = scalar(conn, f"SELECT COUNT(*) FROM RAW.{table}")
    return counts


def source_counts(sources: list[str], window: Window) -> dict[str, int]:
    out: dict[str, int] = {}
    paths = default_paths()
    if "postgres" in sources:
        from sources.postgres.load_olist import connect as pg_connect

        with pg_connect() as pg, pg.cursor() as cur:
            params = {"start": window.start_ts, "end": window.end_ts}
            for t in postgres.PG_TABLES:
                query = f"SELECT count(*) FROM ({postgres.build_query(t)}) q"
                cur.execute(query, params if t.incremental else None)
                out[t.raw_table] = cur.fetchone()[0]
    if "helpdesk" in sources:
        s = HelpdeskSettings.from_env()
        client = helpdesk.HelpdeskClient.from_settings(s.url, s.token)
        since, before = helpdesk.utc_midnight(window.start), helpdesk.utc_midnight(window.end)
        out[helpdesk.RAW_TABLE] = sum(1 for _ in client.iter_tickets(since, before))
    if "marketing" in sources:
        for table in marketing.TABLES:
            expected = ddl.data_columns(marketing.raw_table(table))
            out[marketing.raw_table(table)] = sum(
                marketing.check_and_count(marketing.daily_file(paths.marketing, table, d), expected)
                for d in window.days()
            )
    if "usage_logs" in sources:
        uploads, _ = usage_logs.plan_uploads(paths.usage_logs, window)
        out[USAGE_KEY] = len(uploads)
    if "fx" in sources:
        out[fx.RAW_TABLE] = len(fx.fetch_rates(fx.default_getter(), window))
    if "salesforce" in sources:
        sf = salesforce.connect(SalesforceSettings.from_env())
        out[salesforce.RAW_TABLE] = salesforce.count_contacts(sf)
    return out


def value_checks(conn: Any, window: Window) -> list[tuple[str, Any, Any]]:
    from sources.postgres.load_olist import connect as pg_connect

    rows = []
    with pg_connect() as pg, pg.cursor() as cur:
        for table, sf_expr, pg_expr in VALUE_CHECKS:
            t = postgres.PG_TABLES_BY_NAME[table.removeprefix("POSTGRES_").lower()]
            params = {"start": window.start_ts, "end": window.end_ts} if t.incremental else None
            cur.execute(f"SELECT {pg_expr} FROM ({postgres.build_query(t)}) t", params)
            rows.append(
                (
                    f"{table} {sf_expr}",
                    scalar(conn, f"SELECT {sf_expr} FROM RAW.{table}"),
                    cur.fetchone()[0],
                )
            )
    return rows


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--sources", nargs="+", choices=SOURCES, default=list(SOURCES))
    parser.add_argument(
        "--chunks",
        nargs=2,
        default=["month", "all"],
        metavar=("RUN1", "RUN2"),
        choices=["day", "month", "all"],
        help="window size for each run",
    )
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s", datefmt="%H:%M:%S")
    quiet_library_logs()
    window = simulated_history()

    with connect(SnowflakeSettings.from_env()) as conn:
        started = scalar(conn, "SELECT CURRENT_TIMESTAMP()")
        loader = RawLoader(conn)
        runs = []
        for attempt, chunk in enumerate(args.chunks, start=1):
            t0 = datetime.now()
            for source in args.sources:
                load_source(loader, source, window, chunk)
            runs.append(snapshot(conn, args.sources))
            logging.info("run %d (%s windows) finished in %s", attempt, chunk, datetime.now() - t0)
        expected = source_counts(args.sources, window)
        not_ok = scalar(
            conn,
            "SELECT COUNT(*) FROM RAW.LOAD_LOG WHERE started_at >= %(t)s AND status <> 'succeeded'",
            {"t": started},
        )
        values = value_checks(conn, window) if "postgres" in args.sources else []

    failures = 0
    print(f"\nRun 1: {args.chunks[0]} windows, run 2: {args.chunks[1]} windows")
    print(f"{'CHECK':<44}{'RUN 1':>12}{'RUN 2':>12}{'SOURCE':>12}  RESULT")
    for key in runs[0]:
        a, b, src = runs[0][key], runs[1][key], expected[key]
        ok = a == b == src
        failures += not ok
        print(f"{key:<44}{a:>12,}{b:>12,}{src:>12,}  {'PASS' if ok else 'FAIL'}")
    for name, sf_value, pg_value in values:
        ok = str(sf_value) == str(pg_value)
        failures += not ok
        print(f"{name:<44}{str(sf_value):>24}{str(pg_value):>24}  {'PASS' if ok else 'FAIL'}")
    failures += not_ok != 0
    print(
        f"{'loads not succeeded in LOAD_LOG':<44}{not_ok:>36,}  {'PASS' if not_ok == 0 else 'FAIL'}"
    )
    print(f"\n{'ALL CHECKS PASSED' if failures == 0 else f'{failures} CHECK(S) FAILED'}")
    return 0 if failures == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
