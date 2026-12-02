import dataclasses
import re
from collections import defaultdict
from datetime import timedelta

import pytest

from generators import identity, marketing
from generators.common import daterange
from generators.marketing import parse_utc, read_daily
from tests.conftest import fid

HASH = re.compile(r"^[0-9a-f]{64}$")


def generate(olist, paths, cfg):
    identity.run(olist, paths, cfg)
    marketing.run(olist, paths, cfg)
    return {t: read_daily(paths, t) for t in marketing.TABLES}


@pytest.fixture
def busy(cfg):
    """Everyone subscribes and engages a lot, so the tiny fixture produces plenty of events."""
    return dataclasses.replace(
        cfg,
        marketing_opt_in_rate=1.0,
        email_audience_share_range=(0.5, 0.6),
        email_open_rate_mean=0.5,
        email_click_given_open=0.5,
        email_unsubscribe_rate=0.02,
    )


def test_every_day_has_a_file_for_every_table(olist, paths, cfg):
    generate(olist, paths, cfg)
    days = list(daterange(cfg.sim_start.date(), cfg.sim_end.date()))
    for table in marketing.TABLES:
        files = sorted((paths.marketing / table).glob("dt=*/*.csv"))
        assert len(files) == len(days)
        assert files[0].name == f"{table}_{days[0].isoformat()}.csv"


def test_only_hashed_emails_leave_the_identity_spine(olist, paths, busy):
    data = generate(olist, paths, busy)
    for row in data["email_events"] + data["email_attributions"]:
        assert HASH.match(row["user_hash"])
    raw = "".join(p.read_text() for p in paths.marketing.rglob("*.csv"))
    assert "@" not in raw


def test_event_order_and_subscription_rules(olist, paths, busy):
    data = generate(olist, paths, busy)
    people = identity.load_identity(paths).person_by_hash()
    sends, opens, unsubs = {}, {}, {}
    for e in data["email_events"]:
        key, ts = (e["campaign_id"], e["user_hash"]), parse_utc(e["event_ts"])
        {"send": sends, "open": opens, "unsubscribe": unsubs}.get(e["event_type"], {})[key] = ts
        if e["event_type"] == "send":
            assert ts >= people[e["user_hash"]].opt_in_at  # never mailed before opting in
        elif e["event_type"] == "open":
            assert ts > sends[key]
        elif e["event_type"] == "click":
            assert ts > opens[key] > sends[key]
            assert e["link_url"].endswith(f"utm_campaign={e['campaign_id']}")
    assert unsubs, "fixture config should produce at least one unsubscribe"
    first_unsub: dict[str, object] = {}
    for (_c, h), ts in unsubs.items():
        first_unsub[h] = min(ts, first_unsub.get(h, ts))
    for (_c, h), ts in sends.items():
        assert h not in first_unsub or ts < first_unsub[h]  # nothing sent after unsubscribing


def test_attributions_have_a_prior_click_within_seven_days(olist, paths, busy):
    data = generate(olist, paths, busy)
    clicks = defaultdict(list)
    for e in data["email_events"]:
        if e["event_type"] == "click":
            clicks[e["user_hash"]].append((parse_utc(e["event_ts"]), e["campaign_id"]))
    for a in data["email_attributions"]:
        order = olist.order_by_id[a["order_id"]]
        purchase = parse_utc(a["attributed_at"])
        assert purchase == order.purchase_utc
        window = [
            c for c in clicks[a["user_hash"]] if purchase - timedelta(days=7) <= c[0] < purchase
        ]
        assert max(window) == (parse_utc(a["click_ts"]), a["campaign_id"])  # the LAST click
        assert a["revenue_brl"] == str(olist.payment_total_by_order[order.order_id])


def test_subscribed_customers_orders_get_tied_clicks(olist, paths, busy):
    tied = dataclasses.replace(
        busy, email_forced_click_order_share=1.0, opt_in_before_first_purchase_share=1.0
    )
    data = generate(olist, paths, tied)
    attributed = {a["order_id"] for a in data["email_attributions"]}
    # Alice subscribed before her first order; her repeat order (2018-01-15) follows the
    # 2018-01-09 Tuesday campaign, so a click is generated and the order is credited.
    assert fid("ord_none1") in attributed


def test_ad_spend_one_row_per_day_and_channel(olist, paths, cfg):
    data = generate(olist, paths, cfg)
    days = list(daterange(cfg.sim_start.date(), cfg.sim_end.date()))
    assert len(data["ad_spend"]) == len(days) * 3
    for row in data["ad_spend"]:
        assert float(row["spend_brl"]) > 0
        assert int(row["impressions"]) >= int(row["clicks"]) >= 0
        assert row["campaign_id"] == marketing.paid_campaign_id(
            row["channel"], parse_utc(row["date"] + "T00:00:00Z").date()
        )
    campaign_ids = {c["campaign_id"] for c in data["campaigns"]}
    assert {r["campaign_id"] for r in data["ad_spend"]} <= campaign_ids


def test_generation_is_deterministic(olist, paths, busy):
    first = generate(olist, paths, busy)
    assert generate(olist, paths, busy) == first
