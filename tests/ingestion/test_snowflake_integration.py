"""Against the real Snowflake account in .env (make test-snowflake). Small and cheap: one
month of FX rates and marketing ad spend. The full proof is scripts/check_ingestion.py."""

from datetime import date

import pytest

from ingestion import cli, fx
from ingestion.windows import Window

pytestmark = pytest.mark.snowflake
JAN = Window(date(2017, 1, 1), date(2017, 2, 1))


@pytest.fixture(scope="module")
def loader():
    from ingestion.config import SnowflakeSettings
    from ingestion.snowflake_io import RawLoader, connect

    conn = connect(SnowflakeSettings.from_env())
    cli.init_raw(conn)
    yield RawLoader(conn)
    conn.close()


def count(loader, table: str, w: Window) -> int:
    cur = loader.conn.cursor()
    cur.execute(
        f"SELECT COUNT(*) FROM RAW.{table} WHERE _WINDOW_KEY >= %(s)s AND _WINDOW_KEY < %(e)s",
        {"s": w.start, "e": w.end},
    )
    return cur.fetchone()[0]


def test_fx_reload_is_idempotent_and_chunk_size_does_not_matter(loader):
    expected = len(fx.fetch_rates(fx.default_getter(), JAN))
    cli.load_fx(loader, JAN, "all")
    first = count(loader, "FX_RATES", JAN)
    cli.load_fx(loader, JAN, "day")  # same month as 31 one-day windows, weekends included
    assert first == count(loader, "FX_RATES", JAN) == expected > 0


def test_marketing_reload_is_idempotent(loader):
    cli.load_marketing(loader, JAN, "all")
    first = count(loader, "MARKETING_AD_SPEND", JAN)
    cli.load_marketing(loader, JAN, "all")
    assert first == count(loader, "MARKETING_AD_SPEND", JAN) > 0


# --- Phase 3: Spark output (needs `make spark-usage` to have run locally) ---------------

BLACK_FRIDAY = Window(date(2017, 11, 24), date(2017, 11, 25))  # São Paulo day


def test_usage_sessions_types_survive_parquet_to_snowflake(loader):
    """One day of sessions, loaded twice: the counts don't change, and the types the Spark
    Parquet carries (a list, microsecond timestamps, a date, a boolean) land as ARRAY,
    TIMESTAMP_TZ, DATE and BOOLEAN with the same values as the local files."""
    import pyarrow.parquet as pq

    from ingestion import usage_features
    from spark.paths import default_spark_paths

    paths = default_spark_paths()
    files = sorted(paths.session_day(BLACK_FRIDAY.start).glob("*.parquet"))
    local = pq.read_table(files).to_pylist()
    for _ in range(2):
        usage_features.load(loader, paths, BLACK_FRIDAY, "all")
        assert count(loader, "USAGE_SESSIONS", BLACK_FRIDAY) == len(local) > 0

    with_order = next(r for r in local if r["order_ids"])
    cur = loader.conn.cursor()
    cur.execute(
        "SELECT DATE_PART(EPOCH_MICROSECOND, SESSION_START), "
        "DATE_PART(TIMEZONE_HOUR, SESSION_START), ACTIVITY_DATE, "
        "ARRAY_SIZE(ORDER_IDS), ORDER_IDS[0]::VARCHAR, CROSSES_MIDNIGHT, DURATION_SECONDS "
        "FROM RAW.USAGE_SESSIONS WHERE SESSION_ID = %(id)s",
        {"id": with_order["session_id"]},
    )
    start_us, offset_hours, activity_date, n_orders, first_order, crosses, duration = cur.fetchone()
    # The same instant to the microsecond, stored with a UTC offset (compare values, not the
    # way Snowflake chooses to print them).
    expected_us = round(with_order["session_start"].timestamp() * 1_000_000)
    assert (start_us, offset_hours) == (expected_us, 0)
    assert activity_date == with_order["activity_date"] == BLACK_FRIDAY.start
    assert (n_orders, first_order) == (len(with_order["order_ids"]), with_order["order_ids"][0])
    assert crosses == with_order["crosses_midnight"]
    assert duration == with_order["duration_seconds"]
