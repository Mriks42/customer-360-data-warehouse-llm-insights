"""Phase 5 done-when: backfilling days through Airflow, twice, changes nothing.

RAW already holds the whole history, so re-running any business days must leave every
table exactly as it was: loads replace their window, full reloads reload the same rows,
Spark rewrites the same sessions, dbt rebuilds the same marts, and the snapshot adds no
version when nothing changed. The check:

    fingerprint ─► backfill [START, END] ─► fingerprint ─► backfill again ─► fingerprint

and all three fingerprints must be identical, for every RAW table (except LOAD_LOG, which
records every load by design), every mart and the CRM snapshot. Fingerprints are the
Phase 4 parity measures (scripts/check_dbt_parity.py): per column, counts, sums, min/max,
distinct counts; load metadata (columns starting with "_") is skipped, since it records
when a row was loaded.

The backfills go through the real scheduler (`airflow backfill create` in the running
Airflow, reprocessing completed days), and every run must succeed.

    uv run --env-file .env python -m scripts.check_backfill --dag c360_daily_local \
        --start 2017-10-14 --end 2017-10-16
    make check-backfill DAG=c360_daily START=2018-03-05 END=2018-03-06   # Snowflake: credits
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
import time
from datetime import UTC, date, datetime, timedelta
from zoneinfo import ZoneInfo

import duckdb

from ingestion.config import SnowflakeSettings
from ingestion.duckdb_io import default_path
from ingestion.snowflake_io import connect as snowflake_connect
from scripts.check_dbt_parity import aggregates, kind, same

SP = ZoneInfo("America/Sao_Paulo")
SCHEMAS = ("raw", "marts", "snapshots")
SKIP_TABLES = {"raw.load_log"}
TARGET_OF = {"c360_daily_local": "duckdb", "c360_daily": "snowflake"}
POLL_SECONDS = 20


# --- Fingerprints ---------------------------------------------------------------------------


def snowflake_kind(data_type: str) -> str:
    t = data_type.upper()
    if t in ("NUMBER", "FLOAT"):
        return "number"
    if t == "BOOLEAN":
        return "boolean"
    if t == "DATE" or t.startswith("TIMESTAMP"):
        return "time"
    if t in ("VARIANT", "ARRAY", "OBJECT"):
        return "skip"  # payloads: compared through the columns dbt parses from them
    return "text"


class Warehouse:
    """Runs fingerprint queries on one target; opened per fingerprint (DuckDB allows one
    writer, and Airflow's tasks are the writers between fingerprints)."""

    def __init__(self, target: str):
        self.target = target

    def fingerprints(self) -> dict[str, dict[str, object]]:
        if self.target == "duckdb":
            conn = duckdb.connect(str(default_path()), read_only=True)
            conn.execute("SET TimeZone = 'UTC'")
            try:
                return self._all(lambda sql: conn.execute(sql).fetchall(), kind, "duckdb")
            finally:
                conn.close()
        conn = snowflake_connect(SnowflakeSettings.dbt_from_env())
        conn.cursor().execute("ALTER SESSION SET QUERY_TAG = 'c360:check_backfill'")
        try:

            def run(sql: str) -> list[tuple]:
                cur = conn.cursor()
                cur.execute(sql)
                return cur.fetchall()

            return self._all(run, snowflake_kind, "snowflake")
        finally:
            conn.close()

    def _all(self, run, to_kind, engine: str) -> dict[str, dict[str, object]]:
        schemas = ", ".join(f"'{s}'" for s in SCHEMAS)
        cols = run(
            "select lower(table_schema), lower(table_name), column_name, data_type "
            "from information_schema.columns "
            f"where lower(table_schema) in ({schemas}) "
            "order by 1, 2, ordinal_position"
        )
        tables: dict[str, list[tuple[str, str]]] = {}
        for schema, table, col, typ in cols:
            name = f"{schema}.{table}"
            if name in SKIP_TABLES:
                continue
            tables.setdefault(name, [])
            if not col.startswith("_") and to_kind(typ) != "skip":
                tables[name].append((col, to_kind(typ)))
        out = {}
        for name, columns in tables.items():
            pairs = [("rows", "count(*)")]
            for col, k in columns:
                # Snowflake: quote the name exactly as stored (upper case), so a column
                # named like a keyword (RAW.MARKETING_AD_SPEND.DATE) is always read right.
                # aggregates() quotes DuckDB names itself.
                name_sql = col if engine == "duckdb" else f'"{col}"'
                pairs += aggregates(name_sql, k, engine)
            (values,) = run(f"select {', '.join(e for _, e in pairs)} from {name}")
            out[name] = dict(zip([label for label, _ in pairs], values, strict=True))
        return out


def differences(a: dict, b: dict) -> list[str]:
    out = [f"{t}: only in one fingerprint" for t in sorted(set(a) ^ set(b))]
    for table in sorted(set(a) & set(b)):
        for measure, value in a[table].items():
            if not same(value, b[table].get(measure)):
                out.append(f"{table} {measure}: {value!r} -> {b[table].get(measure)!r}")
    return out


# --- Airflow --------------------------------------------------------------------------------


def airflow(*args: str) -> str:
    cmd = ["docker", "compose", "--profile", "airflow", "exec", "-T", "airflow-scheduler"]
    done = subprocess.run([*cmd, "airflow", *args], capture_output=True, text=True)
    if done.returncode:
        raise RuntimeError(f"airflow {' '.join(args)} failed:\n{done.stderr[-2000:]}")
    return done.stdout


def business_day(logical_date: str) -> date:
    return datetime.fromisoformat(logical_date).astimezone(SP).date()


def backfill(dag: str, start: date, end: date, timeout_s: int) -> list[dict]:
    """Backfill [start, end] (business days, inclusive), wait for every run, return them."""
    days = {start + timedelta(days=n) for n in range((end - start).days + 1)}
    requested = datetime.now(UTC)
    airflow("dags", "unpause", dag)
    create = (
        "backfill", "create", "--dag-id", dag,
        "--from-date", f"{start}T00:00:00+00:00", "--to-date", f"{end}T12:00:00+00:00",
        "--reprocess-behavior", "completed",
        # One day at a time: the DAG's max_active_runs doesn't apply to backfills.
        "--max-active-runs", "1",
    )  # fmt: skip
    # Airflow allows one running backfill per DAG, and marks a backfill complete a few
    # seconds after its last run ends. Right after the previous round, wait for that.
    for attempt in range(30):
        try:
            airflow(*create)
            break
        except RuntimeError as err:
            if "AlreadyRunningBackfill" not in str(err) or attempt == 29:
                raise
            time.sleep(10)
    deadline = time.monotonic() + timeout_s
    while True:
        runs = [
            r
            for r in json.loads(airflow("dags", "list-runs", dag, "-o", "json") or "[]")
            if r.get("logical_date") and business_day(r["logical_date"]) in days
        ]
        finished = [
            r
            for r in runs
            if r["state"] in ("success", "failed")
            and r.get("end_date")
            and datetime.fromisoformat(r["end_date"]) > requested
        ]
        if len(finished) == len(days):
            return sorted(finished, key=lambda r: r["logical_date"])
        if time.monotonic() > deadline:
            raise TimeoutError(f"{len(finished)} of {len(days)} runs finished in {timeout_s}s")
        time.sleep(POLL_SECONDS)


def report_runs(runs: list[dict]) -> bool:
    ok = True
    for r in runs:
        took = datetime.fromisoformat(r["end_date"]) - datetime.fromisoformat(r["start_date"])
        day = business_day(r["logical_date"])
        print(f"    {day}  {r['state']:<8} {took.total_seconds() / 60:5.1f} min")
        ok &= r["state"] == "success"
    return ok


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--dag", choices=sorted(TARGET_OF), default="c360_daily_local")
    parser.add_argument("--start", type=date.fromisoformat, required=True, help="business day")
    parser.add_argument("--end", type=date.fromisoformat, required=True, help="inclusive")
    parser.add_argument("--timeout-min", type=int, default=120, help="per backfill")
    args = parser.parse_args(argv)

    wh = Warehouse(TARGET_OF[args.dag])
    print(f"{args.dag} ({wh.target}): backfill {args.start}..{args.end} twice\n")
    t0 = time.monotonic()
    states = [wh.fingerprints()]
    measures = sum(len(m) for m in states[0].values())
    print(f"  fingerprint 0: {len(states[0])} tables, {measures:,} measures")
    ok = True
    for n in (1, 2):
        print(f"  backfill {n}:")
        ok &= report_runs(backfill(args.dag, args.start, args.end, args.timeout_min * 60))
        states.append(wh.fingerprints())
        print(f"  fingerprint {n}: {len(states[n])} tables")

    failures = 0
    print()
    for table, fp in states[0].items():
        diffs = [d for s in states[1:] for d in differences({table: fp}, {table: s.get(table, {})})]
        failures += bool(diffs)
        print(f"  {'FAIL' if diffs else 'PASS'}  {table:<44} rows={fp['rows']:>10,}")
        for d in diffs[:5]:
            print(f"          {d}")
    extra = (set(states[1]) | set(states[2])) - set(states[0])
    for table in sorted(extra):
        failures += 1
        print(f"  FAIL  {table:<44} created by the backfill")
    print(
        f"\n{len(states[0]) - failures}/{len(states[0])} tables identical after two backfills; "
        f"all runs succeeded: {ok}; {(time.monotonic() - t0) / 60:.1f} min"
    )
    return 0 if ok and failures == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
