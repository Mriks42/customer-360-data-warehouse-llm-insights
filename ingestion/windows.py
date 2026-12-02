"""Half-open date windows: the unit of incremental loading.

A window [start, end) includes `start` and excludes `end`. Consecutive windows
([D, D+1), [D+1, D+2), ...) therefore cover time with no gaps and no overlaps, which is what
makes re-running any window safe.

Windows are whole days in the *source's own clock*: Postgres stores São Paulo local time,
so its windows are São Paulo days; every other source uses UTC days. Each source tiles its
own clock without gaps, and dbt converts everything to UTC later.

Because loads delete and re-insert rows by the data's own timestamp (see snowflake_io),
the chunk size doesn't change the result: the daily Airflow DAG uses day windows, and a
backfill can use month windows or one window for all history.
"""

from __future__ import annotations

from collections.abc import Iterator
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta
from typing import Literal

from generators.config import Config

Chunk = Literal["day", "month", "all"]


@dataclass(frozen=True)
class Window:
    start: date
    end: date  # exclusive

    def __post_init__(self) -> None:
        if self.end <= self.start:
            raise ValueError(f"empty window: end {self.end} must be after start {self.start}")

    @property
    def start_ts(self) -> datetime:
        """Midnight at the start of the window (naive, in the source's clock)."""
        return datetime.combine(self.start, time.min)

    @property
    def end_ts(self) -> datetime:
        return datetime.combine(self.end, time.min)

    def days(self) -> Iterator[date]:
        d = self.start
        while d < self.end:
            yield d
            d += timedelta(days=1)

    def chunks(self, size: Chunk) -> list[Window]:
        """Split into consecutive windows that tile this one exactly."""
        if size == "all":
            return [self]
        if size == "day":
            return [Window(d, d + timedelta(days=1)) for d in self.days()]
        out, cur = [], self.start
        while cur < self.end:
            next_month = (cur.replace(day=1) + timedelta(days=32)).replace(day=1)
            out.append(Window(cur, min(next_month, self.end)))
            cur = next_month
        return out

    def __str__(self) -> str:
        return f"[{self.start}, {self.end})"


def simulated_history() -> Window:
    """The whole simulated world, [2016-09-01, 2018-11-01): the default backfill range."""
    cfg = Config()
    return Window(cfg.sim_start.date(), cfg.sim_end.date())


def parse_date(value: str) -> date:
    return date.fromisoformat(value)
