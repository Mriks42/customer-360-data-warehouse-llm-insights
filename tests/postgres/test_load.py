"""Integration test: load the fixture into a throwaway schema in the Docker Postgres.

Run with `make test-integration` (needs `docker compose up postgres` and .env).
"""

from datetime import datetime

import psycopg
import pytest

from generators import identity
from sources.postgres.load_olist import connect, load
from tests.conftest import fid

pytestmark = pytest.mark.integration
SCHEMA = "olist_test"


@pytest.fixture
def conn():
    try:
        c = connect(connect_timeout="3")
    except (psycopg.OperationalError, KeyError) as exc:
        pytest.skip(f"Postgres not reachable: {exc}")
    yield c
    c.execute(f"DROP SCHEMA IF EXISTS {SCHEMA} CASCADE")
    c.commit()
    c.close()


def test_load_is_complete_and_idempotent(conn, paths, olist, cfg):
    identity.run(olist, paths, cfg)
    first = load(conn, paths, schema=SCHEMA)
    assert first == {
        "product_category_name_translation": 3,
        "products": 4,
        "sellers": 2,
        "customer_accounts": 5,  # 5 people ...
        "customers": 7,  # ... behind 7 per-order customer_ids
        "orders": 7,
        "order_items": 7,
        "order_payments": 8,
        "order_reviews": 7,
        "geolocation": 5,
    }
    assert load(conn, paths, schema=SCHEMA) == first  # re-run: same result, no duplicates


def test_types_and_derived_columns(conn, paths, olist, cfg):
    identity.run(olist, paths, cfg)
    load(conn, paths, schema=SCHEMA)

    def scalar(sql: str, key: str):
        return conn.execute(sql.format(s=SCHEMA), (fid(key),)).fetchone()[0]

    # Leading zero survives (text, not integer).
    zip_sql = "SELECT customer_zip_code_prefix FROM {s}.customers WHERE customer_id = %s"
    assert scalar(zip_sql, "cust_late") == "01037"
    # updated_at = latest lifecycle timestamp; for a delivered order, the delivery.
    updated_sql = "SELECT updated_at FROM {s}.orders WHERE order_id = %s"
    assert scalar(updated_sql, "ord_late") == datetime(2017, 3, 20, 15, 0)
    # Exact money: voucher + card sum to price + freight.
    paid_sql = "SELECT sum(payment_value) FROM {s}.order_payments WHERE order_id = %s"
    assert str(scalar(paid_sql, "ord_late")) == "105.00"
    # Embedded newline in a review comment survives COPY.
    msg_sql = "SELECT review_comment_message FROM {s}.order_reviews WHERE review_id = %s"
    assert "\n" in scalar(msg_sql, "rev_low1")
    # The same review_id on two orders is allowed by the composite key.
    dup_sql = "SELECT count(*) FROM {s}.order_reviews WHERE review_id = %s"
    assert scalar(dup_sql, "rev_dup") == 2
    conn.rollback()


def test_constraints_reject_bad_rows(conn, paths, olist, cfg):
    identity.run(olist, paths, cfg)
    load(conn, paths, schema=SCHEMA)
    with pytest.raises(psycopg.errors.CheckViolation):
        conn.execute(f"UPDATE {SCHEMA}.order_reviews SET review_score = 6")
    conn.rollback()
    with pytest.raises(psycopg.errors.CheckViolation):
        conn.execute(f"UPDATE {SCHEMA}.customer_accounts SET email = upper(email)")
    conn.rollback()
