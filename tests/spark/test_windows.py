"""Incremental runs: sessions at the window edge, window-size independence, idempotent
reruns, the "may continue beyond the data read" guard, and missing partitions."""

from __future__ import annotations

from datetime import date

import pytest

from ingestion.windows import Window
from spark import job
from spark.read_plan import History, MissingPartitionError
from spark.sessionize import IncompleteSessionError
from tests.spark import fixture_events as fx
from tests.spark.conftest import rows

MAY_10 = Window(date(2017, 5, 10), date(2017, 5, 11))
MAY_11 = Window(date(2017, 5, 11), date(2017, 5, 12))
LOCAL = fx.HISTORY.local_days()  # São Paulo days 2017-05-05 .. 2017-05-12


def written(spark, paths) -> list[dict]:
    return rows(job.read_sessions(spark, paths), order_by=("device_id", "session_start"))


def test_a_session_spilling_into_the_next_day_belongs_to_the_window_it_started_in(
    spark, spark_paths
):
    job.build_sessions(spark, spark_paths, MAY_11, fx.HISTORY)
    # The São Paulo-midnight session has two events on 05-11 (00:10 and 00:25 local), but
    # it started on 05-10, so the 05-11 window drops it...
    assert not job.processed_days(spark_paths) - {date(2017, 5, 11)}
    assert written(spark, spark_paths) == []  # nothing else starts on local 05-11

    # ...and the 05-10 window finishes it, reading ahead into UTC partition 05-11.
    job.build_sessions(spark, spark_paths, MAY_10, fx.HISTORY)
    (s,) = [r for r in written(spark, spark_paths) if r["device_id"] == "dev-sp-midnight"]
    assert s["event_count"] == 3 and s["activity_date"] == date(2017, 5, 10)


def test_day_windows_give_exactly_the_same_rows_as_one_window(spark, usage_dir, tmp_path):
    by_day = job.SparkPaths(usage_dir, tmp_path / "by_day")
    at_once = job.SparkPaths(usage_dir, tmp_path / "at_once")
    results = job.run(spark, by_day, LOCAL, "day", fx.HISTORY, daily=False)
    job.run(spark, at_once, LOCAL, "all", fx.HISTORY, daily=False)
    assert len(results) == 8 and sum(r.sessions for r in results) == 15
    assert written(spark, by_day) == written(spark, at_once)


def test_rerunning_a_window_replaces_its_days_and_nothing_else(spark, spark_paths):
    job.run(spark, spark_paths, LOCAL, "all", fx.HISTORY, daily=False)
    before = written(spark, spark_paths)
    job.build_sessions(spark, spark_paths, MAY_10, fx.HISTORY)
    assert written(spark, spark_paths) == before  # no duplicates, other days untouched
    files = list(spark_paths.session_day(date(2017, 5, 10)).glob("*.parquet"))
    assert len(files) == 1  # one file per day


def test_days_without_sessions_still_count_as_processed(spark, spark_paths):
    job.run(spark, spark_paths, LOCAL, "all", fx.HISTORY, daily=False)
    empty = spark_paths.session_day(date(2017, 5, 7))  # no fixture events on 05-07
    assert empty.is_dir() and not any(empty.iterdir())
    assert job.processed_days(spark_paths) == set(LOCAL.days())


def test_written_files_carry_activity_date_inside_them_not_only_in_the_folder(spark, spark_paths):
    import pyarrow.parquet as pq

    job.build_sessions(spark, spark_paths, MAY_10, fx.HISTORY)
    (f,) = spark_paths.session_day(date(2017, 5, 10)).glob("*.parquet")
    names = pq.ParquetFile(f).schema_arrow.names
    assert "activity_date" in names and "_window_key" in names and "dt" not in names


def test_a_session_that_may_continue_past_the_data_read_fails_the_run(spark, tmp_path):
    history = History(date(2017, 5, 9), date(2017, 5, 14))
    usage = fx.write_events(tmp_path / "usage", fx.bot_events(), history)
    paths = job.SparkPaths(usage, tmp_path / "spark")
    # The 05-10 window reads UTC 05-10 and 05-11. The bot is still active at 23:40 UTC on
    # 05-11, 20 minutes before the end of what was read.
    with pytest.raises(IncompleteSessionError, match="dev-bot"):
        job.build_sessions(spark, paths, MAY_10, history)
    assert not paths.sessions.exists()  # nothing was written


def test_at_the_end_of_the_history_there_is_nothing_more_to_wait_for(spark, tmp_path):
    history = History(date(2017, 5, 9), date(2017, 5, 12))  # the world ends at 05-12 00:00
    usage = fx.write_events(tmp_path / "usage", fx.bot_events(), history)
    paths = job.SparkPaths(usage, tmp_path / "spark")
    result = job.build_sessions(spark, paths, MAY_10, history)
    assert result.sessions == 1


def test_a_missing_partition_inside_the_history_fails_loudly(spark, tmp_path):
    usage = fx.write_events(tmp_path / "usage", fx.EVENTS, fx.HISTORY)
    (usage / "dt=2017-05-11" / "part-fixture.jsonl.gz").unlink()
    (usage / "dt=2017-05-11").rmdir()
    with pytest.raises(MissingPartitionError, match="2017-05-11"):
        job.build_sessions(spark, job.SparkPaths(usage, tmp_path / "spark"), MAY_10, fx.HISTORY)
