"""Usage-log Spark job: raw events -> sessions (incremental) -> customer daily (full rebuild).

    python -m spark.job                                   # whole history, month windows
    python -m spark.job --start 2017-11-01 --end 2017-12-01 --chunk day

Dates are São Paulo days, [start, end) as everywhere else in the project.

1. Sessions, window by window. For each window: read the raw UTC partitions it needs
   (read_plan), sessionize, keep the sessions that start in the window, check none may
   continue past the data read, and write Parquet to data/spark/usage_sessions/dt=<day>/.
   Re-running a window replaces exactly its days (Spark's dynamic partition overwrite), so
   reruns are idempotent and the window size doesn't change the result.
2. Customer daily, rebuilt in full from all local sessions (see stitch.py for why), to
   data/spark/usage_customer_daily/. Refused if the local session history has gaps.

The Parquet files contain exactly the raw table columns (schemas.to_contract), including
`activity_date`: Spark's partitionBy moves the partition column out of the files and into
the folder name, and COPY INTO reads file contents, so the folders are partitioned on a
copy of the column (`dt`).
"""

from __future__ import annotations

import argparse
import logging
import shutil
import sys
import time
from dataclasses import dataclass
from datetime import date
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from ingestion.windows import Chunk, Window, parse_date
from spark import sessionize, stitch
from spark.paths import SparkPaths, default_spark_paths
from spark.read_plan import (
    History,
    MissingPartitionError,
    check_history_complete,
    plan_read,
    simulated_history,
)
from spark.schemas import (
    DAILY_TABLE,
    EVENT_SCHEMA,
    EVENT_TS_FORMAT,
    SESSIONS_TABLE,
    output_schema,
    to_contract,
)
from spark.session import build_spark

log = logging.getLogger("spark.job")
RAW_SUFFIXES = (".jsonl.gz", ".jsonl")


@dataclass(frozen=True)
class WindowResult:
    window: Window
    partitions_read: int
    sessions: int
    seconds: float

    def summary(self) -> str:
        return (
            f"sessions {str(self.window):<26} read {self.partitions_read:>3} UTC partitions, "
            f"wrote {self.sessions:>9,} sessions  {self.seconds:6.1f}s"
        )


# --------------------------------------------------------------------------------------
# Reading
# --------------------------------------------------------------------------------------


def raw_files(usage_dir: Path, partitions: tuple[date, ...]) -> list[str]:
    """Files of the given UTC partitions. A missing folder means the data hasn't been
    delivered, which is an error; an empty folder means a day without events."""
    files: list[str] = []
    for day in partitions:
        folder = usage_dir / f"dt={day}"
        if not folder.is_dir():
            raise MissingPartitionError(f"no usage-log partition for {day}: {folder}")
        files += sorted(str(f) for f in folder.iterdir() if f.name.endswith(RAW_SUFFIXES))
    return files


def read_events(spark: SparkSession, files: list[str]) -> DataFrame:
    if not files:
        return spark.createDataFrame([], EVENT_SCHEMA)
    return (
        spark.read.schema(EVENT_SCHEMA)
        .option("timestampFormat", EVENT_TS_FORMAT)
        # A malformed line fails the run instead of becoming a row of NULLs.
        .option("mode", "FAILFAST")
        .json(files)
    )


# --------------------------------------------------------------------------------------
# Step 1: sessions, one window at a time
# --------------------------------------------------------------------------------------


def build_sessions(
    spark: SparkSession, paths: SparkPaths, window: Window, history: History
) -> WindowResult:
    started = time.monotonic()
    plan = plan_read(window, history)
    events = read_events(spark, raw_files(paths.usage_logs, plan.partitions))
    # Cached: the completeness check, the per-day counts and the write all reuse it,
    # instead of re-reading and re-sessionizing the raw files three times.
    sessions = sessionize.sessions_in_window(events, window).cache()
    try:
        sessionize.assert_complete(sessions, plan)
        out = to_contract(sessions, SESSIONS_TABLE)
        per_day = {row[0]: row[1] for row in out.groupBy("activity_date").count().collect()}
        (
            out.withColumn("dt", F.col("activity_date"))
            .repartition("dt")  # one file per day
            .sortWithinPartitions("session_start", "device_id")
            .write.mode("overwrite")  # dynamic: replaces only the days written
            .partitionBy("dt")
            .parquet(str(paths.sessions))
        )
    finally:
        sessions.unpersist()
    # A day of the window with no sessions still counts as processed: keep an empty folder,
    # and remove files a previous run may have left there.
    for day in window.days():
        if day not in per_day:
            folder = paths.session_day(day)
            if folder.exists():
                shutil.rmtree(folder)
            folder.mkdir(parents=True)
    return WindowResult(
        window, len(plan.partitions), sum(per_day.values()), time.monotonic() - started
    )


def processed_days(paths: SparkPaths) -> set[date]:
    if not paths.sessions.is_dir():
        return set()
    return {
        date.fromisoformat(p.name.removeprefix("dt="))
        for p in paths.sessions.iterdir()
        if p.is_dir() and p.name.startswith("dt=")
    }


# --------------------------------------------------------------------------------------
# Step 2: customer daily, rebuilt in full
# --------------------------------------------------------------------------------------


def read_sessions(spark: SparkSession, paths: SparkPaths) -> DataFrame:
    """All locally built sessions. The folder's dt= partition column is a copy of
    activity_date, so it's dropped."""
    return spark.read.schema(output_schema(SESSIONS_TABLE)).parquet(str(paths.sessions)).drop("dt")


def rebuild_daily(spark: SparkSession, paths: SparkPaths, history: History) -> int:
    check_history_complete(processed_days(paths), history.local_days())
    daily = to_contract(stitch.daily_features(read_sessions(spark, paths)), DAILY_TABLE)
    daily = daily.orderBy("activity_date", "user_hash").cache()
    try:
        rows = daily.count()
        daily.write.mode("overwrite").parquet(str(paths.daily))
    finally:
        daily.unpersist()
    return rows


# --------------------------------------------------------------------------------------
# CLI
# --------------------------------------------------------------------------------------


def run(
    spark: SparkSession,
    paths: SparkPaths,
    window: Window,
    chunk: Chunk,
    history: History,
    daily: bool = True,
) -> list[WindowResult]:
    results = []
    for w in window.chunks(chunk):
        result = build_sessions(spark, paths, w, history)
        log.info(result.summary())
        results.append(result)
    if daily:
        started = time.monotonic()
        rows = rebuild_daily(spark, paths, history)
        log.info("daily    rebuilt %s rows in %.1fs", f"{rows:,}", time.monotonic() - started)
    return results


def main(argv: list[str] | None = None) -> int:
    history = simulated_history()
    local = history.local_days()
    parser = argparse.ArgumentParser(prog="python -m spark.job", description=__doc__.split("\n")[0])
    parser.add_argument("--start", type=parse_date, default=local.start, help="São Paulo day")
    parser.add_argument("--end", type=parse_date, default=local.end, help="exclusive")
    parser.add_argument("--chunk", choices=["day", "month", "all"], default="month")
    parser.add_argument("--no-daily", action="store_true", help="skip the daily rebuild")
    parser.add_argument("--driver-memory", default="6g")
    args = parser.parse_args(argv)

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s", datefmt="%H:%M:%S")
    started = time.monotonic()
    spark = build_spark(driver_memory=args.driver_memory)
    try:
        results = run(
            spark,
            default_spark_paths(),
            Window(args.start, args.end),
            args.chunk,
            history,
            daily=not args.no_daily,
        )
    finally:
        spark.stop()
    total = sum(r.sessions for r in results)
    print(
        f"Done: {len(results)} windows, {total:,} sessions, "
        f"{time.monotonic() - started:.0f}s in total."
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
