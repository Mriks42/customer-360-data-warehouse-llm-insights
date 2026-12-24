"""Which raw partitions a window needs, and how far the data that was read reaches.

Two clocks meet here:
- Raw files are partitioned by **UTC** day (dt=YYYY-MM-DD), as the generator wrote them.
- Output windows are **São Paulo** days, because a session counts toward the São Paulo day
  it starts on (the business's clock, and the clock of Olist order dates).

A run for São Paulo days [start, end) outputs exactly the sessions that start in that
range. To get those right it must read a margin on both sides:

- **Before** the window: is the first event after local midnight the start of a session, or
  the continuation of one from the previous evening? It's a new session exactly when the
  device's previous event is more than 30 minutes earlier. So 30 minutes of look-back gives
  an exact answer: if no earlier event is visible within it, the gap is over 30 minutes.
- **After** the window: sessions that start before local midnight and run past it must be
  read to the end. How long a session lasts isn't known in advance, so the job checks
  afterwards that every kept session ended more than 30 minutes before the end of the data
  read (the `horizon`); otherwise it might continue in unread data, and the run fails.

Files are read whole, so the margins round out to whole UTC days. With local midnight at
02:00-03:00 UTC, a window [start, end) reads UTC days start..end inclusive: at least 2 hours
before the window and about 21 hours after it.
"""

from __future__ import annotations

import argparse
import sys
from dataclasses import dataclass
from datetime import UTC, date, datetime, time, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

from generators.config import Config
from ingestion.windows import Window, parse_date

SAO_PAULO = ZoneInfo("America/Sao_Paulo")
SESSION_GAP = timedelta(minutes=30)  # a gap of MORE than this starts a new session
ONE_DAY = timedelta(days=1)


class MissingPartitionError(RuntimeError):
    """A raw UTC partition inside the history has no folder: data not delivered (yet)."""


class IncompleteHistoryError(RuntimeError):
    """The local session history has gaps, so a full rebuild would lose days."""


@dataclass(frozen=True)
class History:
    """The UTC days for which raw partitions exist: [utc_start, utc_end).

    Outside this range there is no data by definition (the simulated world begins and ends),
    so missing folders there are expected, and sessions at the very end were cut off by the
    generator itself rather than by our read.
    """

    utc_start: date
    utc_end: date  # exclusive

    @property
    def start_instant(self) -> datetime:
        return datetime.combine(self.utc_start, time.min, tzinfo=UTC)

    @property
    def end_instant(self) -> datetime:
        return datetime.combine(self.utc_end, time.min, tzinfo=UTC)

    def local_days(self) -> Window:
        """The São Paulo days that contain any of the history."""
        first = self.start_instant.astimezone(SAO_PAULO).date()
        last = (self.end_instant - timedelta(microseconds=1)).astimezone(SAO_PAULO).date()
        return Window(first, last + ONE_DAY)


def simulated_history() -> History:
    """[2016-09-01, 2018-11-01) UTC, i.e. São Paulo days [2016-08-31, 2018-11-01)."""
    cfg = Config()
    return History(cfg.sim_start.date(), cfg.sim_end.date())


def local_midnight_utc(day: date) -> datetime:
    """The first instant of São Paulo day `day`, in UTC.

    Brazil's daylight saving time began at midnight (clocks jumped 00:00 -> 01:00), so on
    those days local midnight never happened. zoneinfo then applies the offset in force
    before the jump (-03:00), which yields the day's real first instant: 00:00-03:00 is the
    same instant as 01:00-02:00.
    """
    return datetime.combine(day, time.min, tzinfo=SAO_PAULO).astimezone(UTC)


@dataclass(frozen=True)
class ReadPlan:
    window: Window  # São Paulo days whose sessions this run outputs
    partitions: tuple[date, ...]  # UTC days to read, inside the history
    horizon: datetime  # end (exclusive, UTC) of the data that will have been read
    at_history_end: bool  # True: nothing exists at or after the horizon

    def may_continue(self, session_end: datetime) -> bool:
        """Could a session whose last event is `session_end` have more events we didn't read?

        A next event belongs to the session if it comes at most 30 minutes later, i.e. at or
        before session_end + 30 min. All of that was read only if it's before the horizon.
        """
        return not self.at_history_end and session_end + SESSION_GAP >= self.horizon


def plan_read(window: Window, history: History) -> ReadPlan:
    want_from = local_midnight_utc(window.start) - SESSION_GAP
    want_to = local_midnight_utc(window.end) + SESSION_GAP
    first = max(want_from.date(), history.utc_start)
    last = min(want_to.date(), history.utc_end - ONE_DAY)
    partitions = tuple(Window(first, last + ONE_DAY).days()) if first <= last else ()
    horizon = datetime.combine(last + ONE_DAY, time.min, tzinfo=UTC)
    return ReadPlan(window, partitions, horizon, at_history_end=last + ONE_DAY >= history.utc_end)


def check_history_complete(processed: set[date], local_history: Window) -> None:
    """Refuse a full rebuild unless every São Paulo day from the first one up to the latest
    processed one has been sessionized. A partial local copy (a fresh checkout, a single
    test window) must never replace the full table in Snowflake."""
    if not processed:
        raise IncompleteHistoryError("no sessions have been built yet; run a backfill first")
    expected = set(Window(local_history.start, max(processed) + ONE_DAY).days())
    missing = sorted(expected - processed)
    if missing:
        shown = ", ".join(str(d) for d in missing[:5]) + (" ..." if len(missing) > 5 else "")
        raise IncompleteHistoryError(
            f"{len(missing)} São Paulo day(s) have no sessions built ({shown}); "
            f"run the Spark job for them before rebuilding the daily table"
        )


def missing_partitions(window: Window, history: History, usage_dir: Path) -> list[date]:
    """The UTC partitions a run for `window` would read that haven't been delivered yet.

    Same rule as the Spark job (job.raw_files): a partition is delivered when its folder
    exists; an empty folder is a day without events. Days outside the history are never
    required, because plan_read only asks for days inside it.
    """
    plan = plan_read(window, history)
    return [day for day in plan.partitions if not (usage_dir / f"dt={day}").is_dir()]


NOT_READY_EXIT = 3  # not 1 (any Python crash) or 2 (bad arguments): the sensor waits only on 3


def main(argv: list[str] | None = None) -> int:
    """Readiness check for the Airflow sensor: exit 0 when every raw partition the Spark
    job needs for [start, end) São Paulo days has arrived, NOT_READY_EXIT otherwise.

        python -m spark.read_plan --start 2017-10-15 --end 2017-10-16
    """
    from spark.paths import default_spark_paths

    parser = argparse.ArgumentParser(prog="python -m spark.read_plan", description=main.__doc__)
    parser.add_argument("--start", type=parse_date, required=True, help="São Paulo day")
    parser.add_argument("--end", type=parse_date, required=True, help="exclusive")
    args = parser.parse_args(argv)

    window = Window(args.start, args.end)
    history = simulated_history()
    usage_dir = default_spark_paths().usage_logs
    needed = plan_read(window, history).partitions
    missing = missing_partitions(window, history, usage_dir)
    print(f"window {window} needs UTC partitions {[str(d) for d in needed]} in {usage_dir}")
    if missing:
        print(f"not delivered yet: {[str(d) for d in missing]}")
        return NOT_READY_EXIT
    print("all delivered")
    return 0


if __name__ == "__main__":
    sys.exit(main())
