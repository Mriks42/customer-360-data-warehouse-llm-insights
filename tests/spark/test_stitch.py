"""Who sessions belong to, and the daily features per customer, on the hand-made fixture.
Every expected number below can be checked by reading tests/spark/fixture_events.py."""

from __future__ import annotations

from datetime import date
from decimal import Decimal

import pytest

from generators.marketing import UTM
from ingestion import ddl
from spark import job, stitch
from spark.read_plan import IncompleteHistoryError
from spark.schemas import DAILY_TABLE, output_schema
from tests.spark import fixture_events as fx
from tests.spark.conftest import rows

LOCAL = fx.HISTORY.local_days()


@pytest.fixture(scope="module")
def built(spark, usage_dir, tmp_path_factory) -> job.SparkPaths:
    """The whole fixture through the job: sessions by day, then the daily rebuild."""
    paths = job.SparkPaths(usage_dir, tmp_path_factory.mktemp("spark"))
    job.run(spark, paths, LOCAL, "day", fx.HISTORY, daily=True)
    return paths


@pytest.fixture(scope="module")
def sessions(spark, built):
    return job.read_sessions(spark, built)


@pytest.fixture(scope="module")
def daily(spark, built) -> dict[tuple, dict]:
    df = spark.read.schema(output_schema(DAILY_TABLE)).parquet(str(built.daily))
    return {(r["activity_date"], r["user_hash"]): r for r in rows(df)}


def test_device_owners_are_devices_that_only_ever_logged_in_as_one_person(sessions):
    owners = {r["device_id"]: r["owner_hash"] for r in rows(stitch.device_owners(sessions))}
    assert owners == {"dev-alice-phone": fx.H_ALICE, "dev-alice-laptop": fx.H_ALICE}
    # Not owned: dev-shared (Bob and Carol), dev-two-users (two people in one session),
    # and every device that never logged in.


def test_attribution_backward_forward_and_never_between_two_people(sessions):
    got = sorted(
        (r["device_id"], str(r["activity_date"]), r["user_hash"], r["identified_by"])
        for r in rows(stitch.attribute(sessions))
    )
    assert got == sorted(
        [
            ("dev-alice-phone", "2017-05-06", fx.H_ALICE, "device"),  # before 1st login
            ("dev-alice-phone", "2017-05-10", fx.H_ALICE, "login"),
            ("dev-alice-phone", "2017-05-12", fx.H_ALICE, "device"),  # after, no new login
            ("dev-alice-laptop", "2017-05-10", fx.H_ALICE, "login"),
            ("dev-shared", "2017-05-10", fx.H_BOB, "login"),
            ("dev-shared", "2017-05-10", fx.H_CAROL, "login"),
            # dev-shared's anonymous session could be Bob or Carol: attributed to nobody.
        ]
    )


def test_daily_table_has_one_row_per_customer_day(daily):
    assert set(daily) == {
        (date(2017, 5, 6), fx.H_ALICE),
        (date(2017, 5, 10), fx.H_ALICE),
        (date(2017, 5, 12), fx.H_ALICE),
        (date(2017, 5, 10), fx.H_BOB),
        (date(2017, 5, 10), fx.H_CAROL),
    }


def test_alice_on_the_day_she_bought_from_her_phone_and_abandoned_a_cart_on_her_laptop(daily):
    d = daily[(date(2017, 5, 10), fx.H_ALICE)]
    assert (d["sessions"], d["sessions_logged_in"], d["sessions_stitched"]) == (2, 2, 0)
    assert d["devices"] == 2
    assert d["active_seconds"] == Decimal("1020")  # phone 12 min + laptop 5 min
    assert d["events"] == 9
    assert (d["product_views"], d["searches"], d["add_to_carts"]) == (1, 0, 2)
    assert (d["checkouts_started"], d["purchases"], d["cart_abandon_sessions"]) == (1, 1, 1)
    assert (d["email_sessions"], d["paid_sessions"]) == (0, 0)


def test_alice_before_and_after_her_first_login_through_device_stitching(daily):
    before = daily[(date(2017, 5, 6), fx.H_ALICE)]
    assert (before["sessions"], before["sessions_stitched"], before["email_sessions"]) == (1, 1, 1)
    assert (before["events"], before["active_seconds"]) == (2, Decimal("180"))
    after = daily[(date(2017, 5, 12), fx.H_ALICE)]
    assert (after["sessions"], after["sessions_stitched"], after["product_views"]) == (1, 1, 1)


def test_people_sharing_a_device_get_only_their_own_sessions(daily):
    bob = daily[(date(2017, 5, 10), fx.H_BOB)]
    assert (bob["sessions"], bob["sessions_logged_in"], bob["paid_sessions"]) == (1, 1, 1)
    carol = daily[(date(2017, 5, 10), fx.H_CAROL)]
    assert (carol["sessions"], carol["events"], carol["active_seconds"]) == (1, 2, Decimal("120"))


def test_daily_files_have_exactly_the_raw_table_columns(built):
    import pyarrow.parquet as pq

    files = list(built.daily.glob("*.parquet"))
    assert files
    for f in files:
        assert pq.ParquetFile(f).schema_arrow.names == list(ddl.data_columns(DAILY_TABLE))


def test_the_rebuild_refuses_to_run_on_a_partial_local_history(spark, spark_paths):
    job.build_sessions(spark, spark_paths, LOCAL.chunks("day")[5], fx.HISTORY)  # one day
    with pytest.raises(IncompleteHistoryError):
        job.rebuild_daily(spark, spark_paths, fx.HISTORY)
    assert not spark_paths.daily.exists()


def test_channel_mediums_match_the_marketing_platforms_tags():
    assert UTM["email"][1] == stitch.EMAIL_MEDIUM
    assert set(stitch.PAID_MEDIUMS) == {medium for ch, (_, medium) in UTM.items() if ch != "email"}
