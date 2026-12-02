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
