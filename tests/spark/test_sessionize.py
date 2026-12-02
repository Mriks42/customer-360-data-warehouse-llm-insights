"""Phase 3 done-when: sessionization edge cases on the hand-made fixture
(tests/spark/fixture_events.py): gaps, midnight crossover, logins mid-session, and more."""

from __future__ import annotations

import hashlib
from datetime import date, datetime
from decimal import Decimal

import pytest

from ingestion import ddl
from spark import sessionize
from spark.schemas import EVENT_SCHEMA, SESSIONS_TABLE, output_columns, to_contract
from tests.spark import fixture_events as fx
from tests.spark.conftest import rows


def events_df(spark, events):
    """Events straight into a DataFrame (no files), for small one-off cases."""
    parsed = [{**e, "event_ts": datetime.fromisoformat(e["event_ts"])} for e in events]
    return spark.createDataFrame(parsed, EVENT_SCHEMA)


@pytest.fixture(scope="module")
def sessions(spark, usage_dir):
    """Every fixture session, read from the gzip files the way the job reads them."""
    from spark.job import raw_files, read_events

    partitions = tuple(fx.HISTORY.local_days().days())[1:]  # UTC days 05-06 .. 05-12
    df = read_events(spark, raw_files(usage_dir, partitions))
    return rows(sessionize.sessionize(df), order_by=("device_id", "session_start"))


def of(sessions, device):
    return [s for s in sessions if s["device_id"] == device]


def test_fifteen_sessions_in_total(sessions):
    assert len(sessions) == 15


def test_gap_of_exactly_30_minutes_continues_and_one_millisecond_more_splits(sessions):
    gaps = of(sessions, "dev-gaps")
    assert [s["event_count"] for s in gaps] == [2, 2, 1]
    assert [s["session_start"] for s in gaps] == [
        "2017-05-10 13:00:00.000",
        "2017-05-10 14:00:00.001",  # 30:00.001 after the previous event
        "2017-05-10 15:00:00.001",  # 35 minutes after; the 25-minute gap stayed inside
    ]
    assert gaps[0]["session_end"] == "2017-05-10 13:30:00.000"  # the 30:00 gap stayed inside


def test_session_crossing_sao_paulo_midnight_counts_on_its_start_day(sessions):
    (s,) = of(sessions, "dev-sp-midnight")
    assert s["event_count"] == 3
    assert s["activity_date"] == date(2017, 5, 10)  # started 23:50 local on 05-10
    assert s["crosses_midnight"] is True
    assert s["duration_seconds"] == Decimal("2100")  # 35 minutes


def test_session_crossing_utc_midnight_is_one_session_across_two_files(sessions):
    (s,) = of(sessions, "dev-utc-midnight")
    assert s["event_count"] == 2
    assert s["activity_date"] == date(2017, 5, 10)
    assert s["crosses_midnight"] is False  # 20:50 -> 21:05 local, same São Paulo day


def test_login_mid_session_labels_the_whole_session_without_splitting_it(sessions):
    day1, day5, day7 = of(sessions, "dev-alice-phone")
    assert day5["event_count"] == 6  # 2 anonymous events + login + 3 after it
    assert day5["session_user_hash"] == fx.H_ALICE
    assert (day5["logins"], day5["login_user_count"]) == (1, 1)
    assert (day5["page_views"], day5["product_views"], day5["add_to_carts"]) == (1, 1, 1)
    assert (day5["checkouts_started"], day5["purchases"], day5["order_ids"]) == (1, 1, ["O1"])
    # Sessions without a login of their own stay anonymous here; the device-level stitching
    # happens in stitch.py.
    assert day1["session_user_hash"] is None and day7["session_user_hash"] is None
    assert day1["login_user_count"] == 0 and day1["order_ids"] == []


def test_one_person_on_two_devices_at_once_has_two_sessions(sessions):
    phone = of(sessions, "dev-alice-phone")[1]
    (laptop,) = of(sessions, "dev-alice-laptop")
    assert phone["session_user_hash"] == laptop["session_user_hash"] == fx.H_ALICE
    assert laptop["session_start"] < phone["session_end"]  # they overlap in time


def test_two_people_logging_in_within_one_session_leave_it_unattributed(sessions):
    (s,) = of(sessions, "dev-two-users")
    assert s["login_user_count"] == 2
    assert s["session_user_hash"] is None


def test_duplicates_are_dropped_and_out_of_order_lines_are_sorted(sessions):
    (s,) = of(sessions, "dev-dupes")
    assert s["event_count"] == 3  # 4 lines, one of them a repeat
    assert (s["session_start"], s["session_end"]) == (
        "2017-05-10 10:00:00.000",
        "2017-05-10 10:10:00.000",
    )
    assert (s["page_views"], s["searches"]) == (2, 1)


def test_landing_page_and_utm_come_from_the_first_event(sessions):
    day1 = of(sessions, "dev-alice-phone")[0]
    assert (day1["utm_source"], day1["utm_medium"], day1["utm_campaign"]) == (
        "newsletter",
        "email",
        "cmp-email-1",
    )
    assert day1["landing_page"] == "/"
    assert of(sessions, "dev-anon")[0]["utm_medium"] == "cpc"
    assert of(sessions, "dev-gaps")[1]["utm_medium"] is None


def test_platform_and_distinct_products(sessions):
    (s,) = of(sessions, "dev-sp-midnight")
    assert s["platform"] == "android"
    assert s["distinct_products_viewed"] == 2  # P2 and P3


def test_session_ids_are_deterministic_and_unique(sessions):
    for s in sessions:
        start = s["session_start"].replace(" ", "T") + "000Z"  # microseconds, UTC
        assert s["session_id"] == hashlib.md5(f"{s['device_id']}|{start}".encode()).hexdigest()
    assert len({s["session_id"] for s in sessions}) == len(sessions)


def test_gaps_are_measured_in_real_time_on_the_night_clocks_jumped_forward(spark):
    (s,) = rows(sessionize.sessionize(events_df(spark, fx.DST_EVENTS)))
    assert s["event_count"] == 2  # 15 real minutes apart, though the local clock moved 75
    assert s["activity_date"] == date(2017, 10, 14)  # 23:50 local on 10-14
    assert s["crosses_midnight"] is True
    assert s["duration_seconds"] == Decimal("900")


def test_output_has_exactly_the_raw_table_columns(spark, usage_dir):
    out = to_contract(sessionize.sessionize(events_df(spark, fx.EVENTS)), SESSIONS_TABLE)
    expected = [*ddl.data_columns(SESSIONS_TABLE), "_window_key"]
    assert out.columns == expected == [c for c, _ in output_columns(SESSIONS_TABLE)]
    assert [f.dataType for f in out.schema.fields] == [t for _, t in output_columns(SESSIONS_TABLE)]
