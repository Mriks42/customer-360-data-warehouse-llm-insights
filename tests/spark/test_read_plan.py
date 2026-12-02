"""Which UTC partitions a São Paulo-day window reads. Plain Python: no Spark needed."""

from datetime import UTC, date, datetime, timedelta

import pytest

from ingestion.windows import Window
from spark.read_plan import (
    History,
    IncompleteHistoryError,
    check_history_complete,
    local_midnight_utc,
    plan_read,
    simulated_history,
)

HISTORY = simulated_history()


def utc(*args) -> datetime:
    return datetime(*args, tzinfo=UTC)


def test_simulated_history_in_sao_paulo_days_starts_the_evening_before():
    # 2016-09-01 00:00 UTC is 21:00 on 2016-08-31 in São Paulo; the data ends at
    # 2018-11-01 00:00 UTC, 21:00 on 2018-10-31.
    assert HISTORY.local_days() == Window(date(2016, 8, 31), date(2018, 11, 1))


def test_a_day_window_reads_its_utc_day_and_the_next():
    plan = plan_read(Window(date(2017, 5, 10), date(2017, 5, 11)), HISTORY)
    # Local 05-10 is 03:00 UTC 05-10 .. 03:00 UTC 05-11.
    assert plan.partitions == (date(2017, 5, 10), date(2017, 5, 11))
    assert plan.horizon == utc(2017, 5, 12)  # ~21 hours past the window's end
    assert not plan.at_history_end


def test_a_month_window_reads_one_extra_day():
    plan = plan_read(Window(date(2017, 5, 1), date(2017, 6, 1)), HISTORY)
    assert plan.partitions[0] == date(2017, 5, 1)
    assert plan.partitions[-1] == date(2017, 6, 1)
    assert len(plan.partitions) == 32


@pytest.mark.parametrize(
    ("day", "expected"),
    [
        (date(2017, 5, 10), utc(2017, 5, 10, 3)),  # standard time, UTC-3
        (date(2017, 11, 10), utc(2017, 11, 10, 2)),  # daylight saving, UTC-2
        # DST began at midnight on 2017-10-15: 00:00 never happened locally. The day's first
        # instant is 01:00-02:00, the same instant as 00:00-03:00.
        (date(2017, 10, 15), utc(2017, 10, 15, 3)),
        # DST ended at midnight on 2018-02-18: the 17th had 25 hours.
        (date(2018, 2, 17), utc(2018, 2, 17, 2)),
        (date(2018, 2, 18), utc(2018, 2, 18, 3)),
    ],
)
def test_local_midnight_in_utc_handles_daylight_saving(day, expected):
    assert local_midnight_utc(day) == expected


def test_the_dst_day_window_still_reads_enough():
    plan = plan_read(Window(date(2017, 10, 15), date(2017, 10, 16)), HISTORY)
    assert plan.partitions == (date(2017, 10, 15), date(2017, 10, 16))


def test_partitions_are_clipped_to_the_history():
    first = plan_read(Window(date(2016, 8, 31), date(2016, 9, 1)), HISTORY)
    assert first.partitions == (date(2016, 9, 1),)  # nothing exists before 2016-09-01 UTC
    last = plan_read(Window(date(2018, 10, 31), date(2018, 11, 1)), HISTORY)
    assert last.partitions == (date(2018, 10, 31),)
    assert last.at_history_end and last.horizon == utc(2018, 11, 1)


def test_a_window_ending_the_day_before_the_last_still_reaches_the_end():
    plan = plan_read(Window(date(2018, 10, 30), date(2018, 10, 31)), HISTORY)
    assert plan.partitions == (date(2018, 10, 30), date(2018, 10, 31))
    assert plan.at_history_end


def test_may_continue_is_exact_at_the_30_minute_boundary():
    plan = plan_read(Window(date(2017, 5, 10), date(2017, 5, 11)), HISTORY)
    cutoff = plan.horizon - timedelta(minutes=30)
    # An event exactly 30:00 after the last one would continue the session, and it would
    # fall exactly on the horizon, which wasn't read.
    assert plan.may_continue(cutoff)
    assert not plan.may_continue(cutoff - timedelta(milliseconds=1))


def test_nothing_may_continue_at_the_end_of_the_history():
    plan = plan_read(Window(date(2018, 10, 31), date(2018, 11, 1)), HISTORY)
    assert not plan.may_continue(utc(2018, 10, 31, 23, 59))


def test_history_complete_check():
    local = History(date(2017, 5, 6), date(2017, 5, 13)).local_days()
    assert local == Window(date(2017, 5, 5), date(2017, 5, 13))
    check_history_complete(set(local.days()), local)
    check_history_complete({date(2017, 5, 5), date(2017, 5, 6)}, local)  # a prefix is fine
    with pytest.raises(IncompleteHistoryError, match="1 São Paulo day"):
        check_history_complete({date(2017, 5, 5), date(2017, 5, 7)}, local)
    with pytest.raises(IncompleteHistoryError, match="2017-05-05"):
        check_history_complete({date(2017, 5, 6)}, local)  # must start at the first day
    with pytest.raises(IncompleteHistoryError, match="backfill"):
        check_history_complete(set(), local)
