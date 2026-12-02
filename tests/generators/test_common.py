import hashlib
import random
import uuid
from datetime import UTC, datetime
from decimal import Decimal

from generators.common import (
    canonical_email,
    email_sha256,
    iso_ms,
    local_to_utc,
    poisson,
    rng,
    stable_uuid,
    to_ms,
    uniform,
)
from tests.conftest import fid


def test_canonical_email_trims_and_lowercases():
    assert canonical_email("  Joao.Silva@Example.COM \t") == "joao.silva@example.com"


def test_email_hash_is_sha256_of_canonical_form():
    expected = hashlib.sha256(b"joao.silva@example.com").hexdigest()
    assert email_sha256("joao.silva@example.com") == expected
    assert email_sha256(" JOAO.Silva@example.com ") == expected  # noisy variant, same hash
    assert len(expected) == 64


def test_local_to_utc_standard_time_crosses_midnight():
    # May: São Paulo is UTC-3, so 21:30 local is 00:30 the next day in UTC.
    assert local_to_utc(datetime(2017, 5, 10, 21, 30)) == datetime(2017, 5, 11, 0, 30, tzinfo=UTC)


def test_local_to_utc_daylight_saving_time():
    # January 2018: Brazil observed DST, so São Paulo was UTC-2.
    assert local_to_utc(datetime(2018, 1, 15, 14, 0)) == datetime(2018, 1, 15, 16, 0, tzinfo=UTC)


def test_rng_is_deterministic_and_namespaced():
    assert rng(1, "name", "x").random() == rng(1, "name", "x").random()
    assert rng(1, "name", "x").random() != rng(1, "name", "y").random()
    assert rng(1, "name", "x").random() != rng(1, "email", "x").random()
    assert rng(1, "name", "x").random() != rng(2, "name", "x").random()


def test_uniform_and_stable_uuid_are_deterministic():
    u = uniform(7, "send", "c1|p1")
    assert 0 <= u < 1 and u == uniform(7, "send", "c1|p1")
    value = stable_uuid(7, "device", "abc|0")
    assert value == stable_uuid(7, "device", "abc|0")
    assert uuid.UUID(value).version == 4


def test_poisson_mean_is_close_to_lambda():
    r = random.Random(0)
    for lam in (0.5, 2.0, 12.0, 50.0):
        draws = [poisson(r, lam) for _ in range(20_000)]
        assert abs(sum(draws) / len(draws) - lam) < 0.05 * lam + 0.02
    assert poisson(r, 0) == 0


def test_iso_ms_matches_datetime_formatting():
    ts = datetime(2017, 11, 24, 23, 59, 58, 123000, tzinfo=UTC)
    assert iso_ms(to_ms(ts)) == "2017-11-24T23:59:58.123Z"


def test_load_olist_parses_fixture(olist):
    assert len(olist.orders) == 7
    assert len(olist.orders_by_customer) == 5  # 7 customer_ids, 5 real people
    assert [o.order_id for o in olist.orders_by_customer[fid("uniq_alice")]] == [
        fid("ord_late"),
        fid("ord_none1"),
    ]
    late = olist.order_by_id[fid("ord_late")]
    assert late.is_late and late.days_late == 5
    assert not olist.order_by_id[fid("ord_low")].is_late
    assert not olist.order_by_id[fid("ord_cancel")].is_late  # never delivered
    assert olist.payment_total_by_order[fid("ord_late")] == Decimal("105.00")  # voucher + card
    assert fid("ord_noitems") not in olist.items_by_order
    assert len(olist.reviews_by_order[fid("ord_low")]) == 2
    assert olist.category_by_product[fid("prod_beauty")] == "health_beauty"
    assert olist.category_by_product[fid("prod_gamer")] == "pc_gamer"  # untranslated fallback
    assert olist.category_by_product[fid("prod_nocat")] == ""
