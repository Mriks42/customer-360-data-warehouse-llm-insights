import dataclasses
import gzip
import json
import random
from collections import defaultdict
from datetime import timedelta

import pytest

from generators import identity, marketing, usage_logs
from generators.common import from_ms, iso_ms, to_ms
from generators.marketing import parse_utc
from tests.conftest import fid


def ts_ms(event: dict) -> int:
    return to_ms(parse_utc(event["event_ts"][:19] + "Z")) + int(event["event_ts"][20:23])


@pytest.fixture
def small(cfg):
    return dataclasses.replace(
        cfg,
        usage_target_events=3000,
        marketing_opt_in_rate=1.0,
        email_audience_share_range=(0.5, 0.6),
        email_open_rate_mean=0.5,
        email_click_given_open=0.5,
    )


def generate(olist, paths, cfg, workers=1):
    identity.run(olist, paths, cfg)
    marketing.run(olist, paths, cfg)
    stats = usage_logs.run(olist, paths, cfg, workers=workers)
    events = []
    for path in sorted(paths.usage_logs.glob("dt=*/*.jsonl.gz")):
        with gzip.open(path, "rt") as fh:
            events += [dict(json.loads(line), _dt=path.parent.name[3:]) for line in fh]
    return stats, events


def file_bytes(paths):
    return {
        p.relative_to(paths.usage_logs): p.read_bytes()
        for p in sorted(paths.usage_logs.rglob("*.gz"))
    }


def test_one_purchase_event_per_order_at_the_exact_utc_time(olist, paths, small):
    _, events = generate(olist, paths, small)
    purchases = [e for e in events if e["event_type"] == "purchase"]
    assert sorted(e["order_id"] for e in purchases) == sorted(o.order_id for o in olist.orders)
    for e in purchases:
        assert ts_ms(e) == to_ms(olist.order_by_id[e["order_id"]].purchase_utc)
        assert e["_dt"] == e["event_ts"][:10]  # partitioned by UTC date


def test_purchase_crossing_midnight_lands_in_next_utc_day(olist, paths, small):
    _, events = generate(olist, paths, small)
    (low,) = [e for e in events if e.get("order_id") == fid("ord_low")]
    # 2017-05-10 21:30 in São Paulo is 2017-05-11 00:30 UTC.
    assert low["_dt"] == "2017-05-11" and low["event_ts"] == "2017-05-11T00:30:00.000Z"


def test_checkout_session_logs_in_before_purchase(olist, paths, small):
    _, events = generate(olist, paths, small)
    spine = identity.load_identity(paths)
    by_device = defaultdict(list)
    for e in events:
        by_device[e["device_id"]].append(e)
    for p in (e for e in events if e["event_type"] == "purchase"):
        order = olist.order_by_id[p["order_id"]]
        window = [
            e for e in by_device[p["device_id"]] if ts_ms(p) - 3_600_000 * 2 <= ts_ms(e) <= ts_ms(p)
        ]
        kinds = [e["event_type"] for e in sorted(window, key=ts_ms)]
        assert kinds[-3:] == ["begin_checkout", "login", "purchase"]
        login = next(e for e in window if e["event_type"] == "login")
        assert login["user_hash"] == spine.customers[order.customer_unique_id].email_sha256


def test_logins_only_on_owner_devices_after_account_exists(olist, paths, small):
    _, events = generate(olist, paths, small)
    spine = identity.load_identity(paths)
    owner = {d.device_id: d.owner_id for ds in spine.devices_by_owner.values() for d in ds}
    by_hash = {p.email_sha256: p for p in spine.customers.values()}
    logins = [e for e in events if e["event_type"] == "login"]
    assert logins
    for e in logins:
        person = by_hash[e["user_hash"]]  # only customers log in, never prospects
        assert owner[e["device_id"]] == person.person_id
        first = olist.first_purchase_utc(person.person_id)
        assert from_ms(ts_ms(e)) >= first - timedelta(hours=2)


def test_identity_fields_follow_the_rules(olist, paths, small):
    _, events = generate(olist, paths, small)
    for e in events:
        assert "session_id" not in e
        assert ("user_hash" in e) == (e["event_type"] == "login")
        assert ("order_id" in e) == (e["event_type"] == "purchase")


def test_email_clicks_open_sessions_with_utm_tags(olist, paths, small):
    _, events = generate(olist, paths, small)
    spine = identity.load_identity(paths)
    people = spine.person_by_hash()
    landings = defaultdict(list)
    for e in events:
        if e.get("utm_medium") == "email":
            landings[(e["device_id"], e["utm_campaign"])].append(ts_ms(e))
    clicks = [r for r in marketing.read_daily(paths, "email_events") if r["event_type"] == "click"]
    assert clicks
    for c in clicks:
        person = people[c["user_hash"]]
        click_ms = to_ms(parse_utc(c["event_ts"]))
        devices = [d.device_id for d in spine.devices_by_owner[person.person_id]]
        found = [t for d in devices for t in landings[(d, c["campaign_id"])]]
        assert any(1000 <= t - click_ms <= 4000 for t in found), c


def test_target_events_only_changes_anonymous_traffic(olist, paths, small):
    known_devices = None

    def known_events(cfg):
        nonlocal known_devices
        _, events = generate(olist, paths, cfg)
        spine = identity.load_identity(paths)
        known_devices = {d.device_id for ds in spine.devices_by_owner.values() for d in ds}
        return events, sorted(
            json.dumps(e, sort_keys=True) for e in events if e["device_id"] in known_devices
        )

    few, known_few = known_events(dataclasses.replace(small, usage_target_events=0))
    many, known_many = known_events(dataclasses.replace(small, usage_target_events=5000))
    assert known_few == known_many
    assert len(many) > len(few)


def test_worker_count_does_not_change_output(olist, paths, small):
    generate(olist, paths, small, workers=1)
    single = file_bytes(paths)
    generate(olist, paths, small, workers=2)
    assert file_bytes(paths) == single


def test_customer_sample_zero_leaves_only_anonymous_traffic(olist, paths, small):
    stats, events = generate(olist, paths, dataclasses.replace(small, usage_customer_sample_pct=0))
    assert stats["usage_customer_events_planned"] == 0
    assert events and not any(e["event_type"] in ("login", "purchase") for e in events)


def test_every_day_is_delivered_even_without_events(olist, paths, small):
    # 3,000 events over 26 months leave many days empty; each still gets its dt= folder,
    # because Spark and the stage loader read a missing folder as "not delivered yet".
    stats, events = generate(olist, paths, small)
    folders = sorted(p.name for p in paths.usage_logs.iterdir())
    days = (small.sim_end.date() - small.sim_start.date()).days
    assert len(folders) == days
    assert folders[0] == f"dt={small.sim_start.date()}"
    assert len({e["_dt"] for e in events}) < days  # some folders really are empty
    assert stats["usage_files"] == sum(1 for _ in paths.usage_logs.glob("dt=*/*.jsonl.gz"))


def test_gap_distribution():
    r = random.Random(1)
    assert all(usage_logs.draw_gap_ms(r, 0.0) <= 15 * 60_000 for _ in range(10_000))
    assert all(20 * 60_000 <= usage_logs.draw_gap_ms(r, 1.0) <= 40 * 60_000 for _ in range(1000))


def test_iso_ms_round_trip_used_by_these_tests():
    assert iso_ms(to_ms(parse_utc("2017-05-11T00:30:00Z"))) == "2017-05-11T00:30:00.000Z"
