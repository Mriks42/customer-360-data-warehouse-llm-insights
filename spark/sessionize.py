"""Raw events -> sessions. Pure DataFrame-in, DataFrame-out functions (no IO), so the unit
tests can feed them a hand-made fixture.

The rules (README, Phase 3):
- A session is one **device's** events with no gap of **more than 30 minutes**. Exactly
  30:00 still continues the session. Per device, not per person: a session is continuous
  activity in one browser or app, and before a login the device is all we know.
- Gaps are measured between instants (UTC), never local wall-clock times, so the night
  Brazil's clocks jumped forward doesn't create a fake one-hour gap.
- A login doesn't start a new session; it labels it. The session belongs to the user who
  logged in, including the anonymous events before the login.
- The whole session counts toward the São Paulo day of its first event (`activity_date`),
  even when it runs past midnight. Splitting it would count one visit as two.
"""

from __future__ import annotations

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

from ingestion.windows import Window as DateWindow
from spark.read_plan import SESSION_GAP, ReadPlan

SESSION_GAP_MS = int(SESSION_GAP.total_seconds() * 1000)
SAO_PAULO_TZ = "America/Sao_Paulo"
# Event types counted into their own columns. Anything else still counts in event_count.
TYPE_COLUMNS = {
    "page_view": "page_views",
    "product_view": "product_views",
    "search": "searches",
    "add_to_cart": "add_to_carts",
    "remove_from_cart": "remove_from_carts",
    "begin_checkout": "checkouts_started",
    "login": "logins",
    "purchase": "purchases",
}


class IncompleteSessionError(RuntimeError):
    """A kept session may continue in data that wasn't read; writing it would truncate it."""


def local_date(ts: Column) -> Column:
    """The São Paulo calendar date of a UTC instant (the tz database handles DST)."""
    return F.to_date(F.from_utc_timestamp(ts, SAO_PAULO_TZ))


def dedupe(events: DataFrame) -> DataFrame:
    """Drop repeated event_ids. Trackers deliver at least once, so the same event can arrive
    twice; the copies are identical, so which one survives doesn't matter."""
    return events.dropDuplicates(["event_id"])


def assign_sessions(events: DataFrame) -> DataFrame:
    """Add `session_start` to every event: the classic "gaps and islands" pattern.

    1. Per device, in time order, compare each event with the previous one (LAG).
    2. An event starts a session if there is no previous event or the gap is > 30 minutes.
    3. The session an event belongs to started at the latest session start up to and
       including that event: a running MAX over the start times.

    Ordering ties (two events in the same millisecond) are broken by event_id, so every run
    produces the same sessions.
    """
    in_order = Window.partitionBy("device_id").orderBy("event_ts", "event_id")
    so_far = in_order.rowsBetween(Window.unboundedPreceding, Window.currentRow)
    gap_ms = F.unix_millis("event_ts") - F.unix_millis(F.lag("event_ts").over(in_order))
    is_start = gap_ms.isNull() | (gap_ms > SESSION_GAP_MS)
    return events.withColumn(
        "session_start", F.max(F.when(is_start, F.col("event_ts"))).over(so_far)
    )


def summarize(events: DataFrame) -> DataFrame:
    """One row per (device_id, session_start) with the session's attributes."""
    first_event = F.struct("event_ts", "event_id")  # "first" = earliest, ties by event_id
    is_type = F.col("event_type")

    def first(col: str) -> Column:
        return F.min_by(col, first_event)

    def count_of(event_type: str) -> Column:
        return F.sum(F.when(is_type == event_type, 1).otherwise(0))

    sessions = events.groupBy("device_id", "session_start").agg(
        F.max("event_ts").alias("session_end"),
        F.count(F.lit(1)).alias("event_count"),
        first("platform").alias("platform"),
        *[count_of(t).alias(c) for t, c in TYPE_COLUMNS.items()],
        F.countDistinct(F.when(is_type == "product_view", F.col("product_id"))).alias(
            "distinct_products_viewed"
        ),
        # Usually zero or one order, but a customer can place two orders within 30 minutes.
        F.array_sort(F.collect_set("order_id")).alias("order_ids"),
        # Where and how the visit started: the landing event carries the utm tags.
        first("page_url").alias("landing_page"),
        first("utm_source").alias("utm_source"),
        first("utm_medium").alias("utm_medium"),
        first("utm_campaign").alias("utm_campaign"),
        F.array_sort(F.collect_set(F.when(is_type == "login", F.col("user_hash")))).alias(
            "login_users"
        ),
    )
    duration_ms = F.unix_millis("session_end") - F.unix_millis("session_start")
    return (
        sessions.withColumn("login_user_count", F.size("login_users"))
        # Exactly one person logged in: the session is theirs. Two different people in one
        # session (a shared computer): don't guess, leave it unattributed.
        .withColumn(
            "session_user_hash", F.when(F.size("login_users") == 1, F.col("login_users")[0])
        )
        .withColumn("activity_date", local_date(F.col("session_start")))
        .withColumn("crosses_midnight", local_date(F.col("session_end")) > F.col("activity_date"))
        .withColumn("duration_seconds", duration_ms.cast("decimal(15,0)") / F.lit(1000))
        # Deterministic id: the same session gets the same id on every run and whatever the
        # window size. md5 is a fingerprint here, not security.
        .withColumn(
            "session_id",
            F.md5(
                F.concat_ws(
                    "|",
                    "device_id",
                    F.date_format("session_start", "yyyy-MM-dd'T'HH:mm:ss.SSSSSS'Z'"),
                )
            ),
        )
        .withColumn("_window_key", F.col("activity_date"))
        .drop("login_users")
    )


def sessionize(events: DataFrame) -> DataFrame:
    """Every session in the events given (no window filter)."""
    return summarize(assign_sessions(dedupe(events)))


def sessions_in_window(events: DataFrame, window: DateWindow) -> DataFrame:
    """The sessions that start on São Paulo days [window.start, window.end).

    Sessions that started before the window and spill into it are dropped here: they belong
    to the previous window, whose run reads far enough ahead to finish them.
    """
    sessions = sessionize(events)
    return sessions.where(
        (F.col("activity_date") >= F.lit(window.start))
        & (F.col("activity_date") < F.lit(window.end))
    )


def assert_complete(sessions: DataFrame, plan: ReadPlan) -> None:
    """Fail if a kept session might continue beyond the data that was read.

    That needs a session still active about 21 hours after the window ends: a bot or a bug,
    never a person. Failing beats writing a truncated session silently. (A production
    pipeline would also cap session length.) At the end of the history nothing more exists,
    so there is nothing to check.
    """
    if plan.at_history_end:
        return
    cutoff = plan.horizon - SESSION_GAP  # session_end >= cutoff <=> may_continue()
    open_sessions = sessions.where(F.col("session_end") >= F.lit(cutoff))
    # Format in Spark (session time zone = UTC): collect() would convert timestamps to the
    # laptop's local zone.
    utc = "yyyy-MM-dd HH:mm:ss"
    example = open_sessions.select(
        "device_id",
        F.date_format("session_start", utc).alias("start"),
        F.date_format("session_end", utc).alias("end"),
    ).first()
    if example is not None:
        raise IncompleteSessionError(
            f"session on device {example.device_id} started {example.start} UTC and is "
            f"still active at {example.end} UTC, within 30 minutes of the end of the data "
            f"read ({plan.horizon:%Y-%m-%d %H:%M} UTC). It may continue in unread data."
        )
