"""Phase 3 verification on the full data. The unit tests on the hand-made fixture are the
"done when"; this script proves the job on the real 20M events, and every Phase 3 number in
the README comes from it.

Local checks (run `make spark-usage` first):
 1. Every raw event lands in exactly one session.
 2. Purchases and logins survive: each real Olist order sits in exactly one session.
 3. Window size doesn't matter: the month-window output equals sessionizing all history at once.
 4. Device stitching against the identity spine (the generator's ground truth): every
    attribution is correct; coverage is reported.
 5. The daily table adds up to the attributed sessions, and every user_hash is a customer.
 6. Inferred vs planned sessions, with the difference explained by the gap distribution.

Snowflake checks (--snowflake; needs .env): load sessions in month windows and the daily
table, count, load everything again as one window, count again, and compare both with the
local Parquet. Every load must be 'succeeded' in RAW.LOAD_LOG.

Run:  uv run python -m scripts.check_usage [--snowflake]
"""

from __future__ import annotations

import argparse
import csv
import json
import sys
import time
from dataclasses import dataclass, field

import pyarrow.compute as pc
import pyarrow.parquet as pq
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import Window as W
from pyspark.sql import functions as F

from generators.config import default_paths
from ingestion.windows import Window
from spark import job, sessionize, stitch
from spark.read_plan import History, simulated_history
from spark.schemas import DAILY_TABLE, SESSIONS_TABLE, output_schema, to_contract
from spark.session import build_spark

MINUTE_MS = 60_000


@dataclass
class Report:
    rows: list[tuple[bool, str, str]] = field(default_factory=list)

    def check(self, name: str, ok: bool, detail: str) -> None:
        self.rows.append((ok, name, detail))
        print(f"  {'PASS' if ok else 'FAIL'}  {name:<50} {detail}", flush=True)

    @staticmethod
    def info(name: str, detail: str) -> None:
        print(f"  INFO  {name:<50} {detail}", flush=True)

    @property
    def ok(self) -> bool:
        return all(ok for ok, _, _ in self.rows)


def n(x: int) -> str:
    return f"{x:,}"


def pct(part: int, whole: int) -> str:
    return f"{100 * part / whole:.2f}%" if whole else "n/a"


# --------------------------------------------------------------------------------------
# Local checks
# --------------------------------------------------------------------------------------


def all_raw_events(spark: SparkSession, paths: job.SparkPaths, history: History) -> DataFrame:
    days = tuple(Window(history.utc_start, history.utc_end).days())
    return job.read_events(spark, job.raw_files(paths.usage_logs, days))


def check_events_and_windows(
    report: Report, spark: SparkSession, events: DataFrame, sessions: DataFrame, history: History
) -> dict:
    raw = events.agg(
        F.count(F.lit(1)).alias("lines"),
        F.countDistinct("event_id").alias("events"),
        F.sum(F.when(F.col("event_type") == "login", 1).otherwise(0)).alias("logins"),
        F.sum(F.when(F.col("event_type") == "purchase", 1).otherwise(0)).alias("purchases"),
    ).first()
    s = sessions.agg(
        F.count(F.lit(1)).alias("sessions"),
        F.sum("event_count").alias("events"),
        F.sum("logins").alias("logins"),
        F.sum("purchases").alias("purchases"),
        F.max("duration_seconds").alias("max_duration"),
        F.sum(F.col("crosses_midnight").cast("int")).alias("cross_sp"),
        F.sum((F.to_date("session_start") != F.to_date("session_end")).cast("int")).alias(
            "cross_utc"
        ),
        F.sum((F.col("login_user_count") > 1).cast("int")).alias("two_user_sessions"),
    ).first()

    report.check(
        "1. every raw event is in exactly one session",
        s.events == raw.events,
        f"SUM(event_count) {n(s.events)} = distinct raw events {n(raw.events)} "
        f"({n(raw.lines)} lines)",
    )

    with open(default_paths().olist / "olist_orders_dataset.csv", newline="") as fh:
        olist_orders = sum(1 for _ in csv.DictReader(fh))
    orders = sessions.select(F.explode("order_ids").alias("order_id"))
    o = orders.agg(F.count(F.lit(1)).alias("n"), F.countDistinct("order_id").alias("d")).first()
    report.check(
        "2a. each real order is in exactly one session",
        o.n == o.d == s.purchases == olist_orders,
        f"{n(o.d)} order ids in sessions, {n(olist_orders)} Olist orders",
    )
    report.check(
        "2b. every login is in a session",
        s.logins == raw.logins,
        f"{n(s.logins)} logins in sessions = {n(raw.logins)} raw login events",
    )

    once = to_contract(sessionize.sessions_in_window(events, history.local_days()), SESSIONS_TABLE)
    only_written = sessions.exceptAll(once).count()
    only_once = once.exceptAll(sessions).count()
    report.check(
        "3. month windows = all history in one window",
        only_written == only_once == 0,
        f"rows only in month-window output: {only_written}, only in one-window: {only_once}",
    )
    report.check(
        "   no session has two people logging in",
        s.two_user_sessions == 0,
        f"{s.two_user_sessions} (generated devices are never shared)",
    )
    report.info("sessions", n(s.sessions))
    report.info("longest session", f"{float(s.max_duration) / 60:.1f} minutes")
    report.info(
        "sessions crossing midnight",
        f"São Paulo midnight: {n(s.cross_sp)} ({pct(s.cross_sp, s.sessions)}); "
        f"UTC midnight would be: {n(s.cross_utc)} ({pct(s.cross_utc, s.sessions)})",
    )
    return {"sessions": s.sessions, "events": raw.events}


def check_stitching(report: Report, spark: SparkSession, sessions: DataFrame) -> DataFrame:
    identity = default_paths().identity
    devices = spark.read.option("header", True).csv(str(identity / "devices.csv"))
    customers = spark.read.option("header", True).csv(str(identity / "customers.csv"))
    truth = (
        devices.where(F.col("owner_type") == "customer")
        .join(customers, devices.owner_id == customers.customer_unique_id)
        .select("device_id", F.col("email_sha256").alias("true_hash"))
    )
    attributed = stitch.attribute(sessions).cache()
    graded = attributed.join(truth, "device_id", "left")
    g = graded.agg(
        F.count(F.lit(1)).alias("attributed"),
        F.sum((F.col("user_hash") == F.col("true_hash")).cast("int")).alias("correct"),
        F.sum((F.col("identified_by") == "login").cast("int")).alias("by_login"),
        F.sum((F.col("identified_by") == "device").cast("int")).alias("by_device"),
    ).first()
    report.check(
        "4a. every attributed session belongs to the device's owner",
        g.correct == g.attributed,
        f"{n(g.correct)} of {n(g.attributed)} correct "
        f"({n(g.by_login)} by their own login, {n(g.by_device)} through the device)",
    )

    on_customer_devices = sessions.join(truth, "device_id")
    total = on_customer_devices.count()
    owners = stitch.device_owners(sessions)
    devices_with_sessions = on_customer_devices.select("device_id").distinct().count()
    owned = owners.join(truth, "device_id")
    owned_right = owned.where(F.col("owner_hash") == F.col("true_hash")).count()
    report.check(
        "4b. every device owner found is the true owner",
        owned_right == owned.count(),
        f"{n(owned_right)} of {n(owned.count())} devices",
    )
    report.info(
        "customer sessions attributed",
        f"{n(g.attributed)} of {n(total)} ({pct(g.attributed, total)}); the rest are on "
        f"devices that never logged in",
    )
    report.info(
        "customer devices linked to their owner",
        f"{n(owned.count())} of {n(devices_with_sessions)} with sessions "
        f"({pct(owned.count(), devices_with_sessions)})",
    )
    return attributed


def check_daily(
    report: Report, spark: SparkSession, paths: job.SparkPaths, attributed: DataFrame
) -> None:
    daily = spark.read.schema(output_schema(DAILY_TABLE)).parquet(str(paths.daily))
    d = daily.agg(
        F.count(F.lit(1)).alias("rows"),
        F.countDistinct("activity_date", "user_hash").alias("keys"),
        F.sum("sessions").alias("sessions"),
        F.sum("events").alias("events"),
        F.sum("purchases").alias("purchases"),
        F.countDistinct("user_hash").alias("customers"),
    ).first()
    a = attributed.agg(
        F.count(F.lit(1)).alias("sessions"),
        F.sum("event_count").alias("events"),
        F.sum("purchases").alias("purchases"),
    ).first()
    report.check(
        "5a. daily table adds up to the attributed sessions",
        (d.sessions, d.events, d.purchases) == (a.sessions, a.events, a.purchases),
        f"sessions {n(d.sessions)}, events {n(d.events)}, purchases {n(d.purchases)}",
    )
    report.check(
        "5b. one row per (activity_date, user_hash)", d.rows == d.keys, f"{n(d.rows)} rows"
    )
    customers = spark.read.option("header", True).csv(
        str(default_paths().identity / "customers.csv")
    )
    strangers = daily.join(
        customers, daily.user_hash == customers.email_sha256, "left_anti"
    ).count()
    report.check(
        "5c. every user_hash in the daily table is a customer",
        strangers == 0,
        f"{n(d.customers)} customers, {strangers} unknown hashes",
    )


def explain_session_count(report: Report, events: DataFrame, inferred: int) -> None:
    """Planned sessions (what the generator meant) vs inferred sessions (what Spark finds).

    inferred = planned + splits - merges, where
      splits: a planned session with a within-session gap over 30 minutes (the generator
              makes ~1% of gaps 20-40 minutes long, so about half of those split);
      merges: two planned sessions on one device less than 30 minutes apart.
    """
    counts = json.loads(default_paths().manifest.read_text())["generator_counts"]
    planned = sum(v for k, v in counts.items() if k.startswith("sessions_"))
    in_order = W.partitionBy("device_id").orderBy("event_ts", "event_id")
    gap = F.unix_millis("event_ts") - F.unix_millis(F.lag("event_ts").over(in_order))
    g = (
        sessionize.dedupe(events)
        .select(gap.alias("gap"))
        .agg(
            F.sum(
                ((F.col("gap") >= 20 * MINUTE_MS) & (F.col("gap") <= 30 * MINUTE_MS)).cast("int")
            ).alias("kept"),
            F.sum(
                ((F.col("gap") > 30 * MINUTE_MS) & (F.col("gap") <= 40 * MINUTE_MS)).cast("int")
            ).alias("split"),
        )
        .first()
    )
    diff = inferred - planned
    report.check(
        "6. inferred vs planned sessions is explained by long gaps",
        0 <= diff <= g.split,
        f"inferred {n(inferred)} - planned {n(planned)} = {diff:+,}; gaps of 30-40 min "
        f"(splits, at most): {n(g.split)}",
    )
    report.info(
        "gaps of 20-30 minutes kept inside a session",
        f"{n(g.kept)}; so ~{n(g.split - diff)} "
        "planned sessions merged with a neighbour under 30 minutes away",
    )


def run_local(report: Report, spark: SparkSession, paths: job.SparkPaths, history: History) -> None:
    events = all_raw_events(spark, paths, history).cache()
    sessions = job.read_sessions(spark, paths).cache()
    facts = check_events_and_windows(report, spark, events, sessions, history)
    attributed = check_stitching(report, spark, sessions)
    check_daily(report, spark, paths, attributed)
    explain_session_count(report, events, facts["sessions"])


# --------------------------------------------------------------------------------------
# Snowflake checks
# --------------------------------------------------------------------------------------


def local_parquet_totals(paths: job.SparkPaths) -> dict[str, tuple[int, int, int]]:
    """(rows, SUM(events), SUM(purchases)) per table, read from the local Parquet files with
    pyarrow: an independent count of what Snowflake should hold."""

    def totals(files: list, events_col: str) -> tuple[int, int, int]:
        rows = events = purchases = 0
        for f in files:
            t = pq.read_table(f, columns=[events_col, "purchases"])
            rows += t.num_rows
            events += int(pc.sum(t[events_col]).as_py() or 0)
            purchases += int(pc.sum(t["purchases"]).as_py() or 0)
        return rows, events, purchases

    return {
        SESSIONS_TABLE: totals(sorted(paths.sessions.rglob("*.parquet")), "event_count"),
        DAILY_TABLE: totals(sorted(paths.daily.glob("*.parquet")), "events"),
    }


def run_snowflake(report: Report, paths: job.SparkPaths, history: History) -> None:
    from ingestion import usage_features
    from ingestion.config import SnowflakeSettings
    from ingestion.snowflake_io import RawLoader, connect, quiet_library_logs

    quiet_library_logs()
    local = local_parquet_totals(paths)
    window = history.local_days()
    queries = {
        SESSIONS_TABLE: "SELECT COUNT(*), SUM(EVENT_COUNT), SUM(PURCHASES) FROM RAW.USAGE_SESSIONS",
        DAILY_TABLE: "SELECT COUNT(*), SUM(EVENTS), SUM(PURCHASES) FROM RAW.USAGE_CUSTOMER_DAILY",
    }

    def snapshot(conn) -> dict[str, tuple]:
        out = {}
        for table, sql in queries.items():
            cur = conn.cursor()
            cur.execute(sql)
            out[table] = tuple(int(v or 0) for v in cur.fetchone())
            cur.close()
        return out

    with connect(SnowflakeSettings.from_env()) as conn:
        loader = RawLoader(conn)
        started = time.monotonic()
        first = usage_features.load(loader, paths, window, "month")
        snap1 = snapshot(conn)
        second = usage_features.load(loader, paths, window, "all")
        snap2 = snapshot(conn)
        print(f"  ({len(first) + len(second)} loads in {time.monotonic() - started:.0f}s)")
        load_ids = [r.load_id for r in first + second]
        cur = conn.cursor()
        cur.execute(
            "SELECT COUNT(*) FROM RAW.LOAD_LOG WHERE STATUS <> 'succeeded' AND LOAD_ID IN "
            f"({', '.join(['%s'] * len(load_ids))})",
            load_ids,
        )
        not_ok = cur.fetchone()[0]

    for table in queries:
        fmt = ", ".join(n(v) for v in snap2[table])
        report.check(
            f"7. {table}: month windows = one window",
            snap1[table] == snap2[table],
            f"(rows, events, purchases) identical after both runs: {fmt}",
        )
        report.check(
            f"   {table} = local Parquet",
            snap2[table] == local[table],
            f"Snowflake {fmt}; local {', '.join(n(v) for v in local[table])}",
        )
    report.check("8. every load succeeded in LOAD_LOG", not_ok == 0, f"{not_ok} not succeeded")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--snowflake", action="store_true", help="also load and check Snowflake")
    parser.add_argument("--skip-local", action="store_true", help="only the Snowflake checks")
    args = parser.parse_args(argv)

    paths, history, report = job.default_spark_paths(), simulated_history(), Report()
    if not args.skip_local:
        print("Local checks (Spark on the full raw usage logs)\n")
        spark = build_spark(app_name="c360-check-usage", ui=False)
        try:
            run_local(report, spark, paths, history)
        finally:
            spark.stop()
    if args.snowflake:
        print("\nSnowflake checks\n")
        run_snowflake(report, paths, history)
    failed = sum(not ok for ok, _, _ in report.rows)
    print(f"\n{len(report.rows) - failed}/{len(report.rows)} checks passed")
    return 0 if report.ok else 1


if __name__ == "__main__":
    sys.exit(main())
