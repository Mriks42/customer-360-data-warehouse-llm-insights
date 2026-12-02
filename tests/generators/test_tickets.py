import dataclasses
import json
from datetime import UTC, datetime, timedelta

import pytest

from generators import identity, tickets
from generators.common import canonical_email, read_csv
from tests.conftest import fid


def _parse(ts: str) -> datetime:
    return datetime.strptime(ts, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=UTC)


def generate(olist, paths, cfg):
    identity.run(olist, paths, cfg)
    tickets.run(olist, paths, cfg)
    with open(paths.helpdesk / "tickets.jsonl", encoding="utf-8") as fh:
        rows = [json.loads(line) for line in fh]
    labels = {int(r["ticket_id"]): r for r in read_csv(paths.truth / "ticket_labels.csv")}
    return rows, labels


@pytest.fixture
def no_baseline(cfg):
    return dataclasses.replace(cfg, ticket_baseline_rate=0.0)


def test_only_trigger_orders_get_tickets(olist, paths, no_baseline):
    rows, labels = generate(olist, paths, no_baseline)
    by_order = {labels[t["ticket_id"]]["order_id"]: labels[t["ticket_id"]] for t in rows}
    assert set(by_order) == {fid("ord_late"), fid("ord_low"), fid("ord_both")}
    assert by_order[fid("ord_late")]["trigger"] == "late_delivery"
    assert by_order[fid("ord_late")]["topic"] == "delivery_delay"
    assert by_order[fid("ord_late")]["severity"] == "frustrated"  # 5 days late
    assert by_order[fid("ord_low")]["trigger"] == "low_review"  # worst of its 2 reviews is 1
    assert by_order[fid("ord_low")]["topic"] in tickets.LOW_REVIEW_TOPICS
    assert by_order[fid("ord_low")]["severity"] == "angry"
    assert by_order[fid("ord_both")]["trigger"] == "late_and_low_review"
    assert by_order[fid("ord_both")]["severity"] == "angry"


def test_baseline_rate_one_gives_every_order_a_ticket(olist, paths, cfg):
    rows, labels = generate(olist, paths, dataclasses.replace(cfg, ticket_baseline_rate=1.0))
    assert len(rows) == 7
    assert len({labels[t["ticket_id"]]["order_id"] for t in rows}) == 7  # one per order


def test_ticket_ids_follow_creation_order(olist, paths, no_baseline):
    rows, labels = generate(olist, paths, no_baseline)
    assert [t["ticket_id"] for t in rows] == [1, 2, 3]
    assert [t["created_at"] for t in rows] == sorted(t["created_at"] for t in rows)
    assert labels[1]["order_id"] == fid("ord_late")


def test_timestamps_are_consistent(olist, paths, cfg):
    rows, labels = generate(olist, paths, dataclasses.replace(cfg, ticket_baseline_rate=1.0))
    for t in rows:
        order = olist.order_by_id[labels[t["ticket_id"]]["order_id"]]
        created = _parse(t["created_at"])
        stamps = [_parse(c["created_at"]) for c in t["comments"]]
        assert created >= order.purchase_utc
        assert stamps == sorted(stamps) and stamps[0] == created
        assert t["comments"][0]["author_type"] == "customer"
        assert t["description"] == t["comments"][0]["body"]
        assert _parse(t["updated_at"]) >= stamps[-1]
        if t["status"] == "closed":
            assert _parse(t["updated_at"]) == _parse(t["solved_at"]) + timedelta(days=4)
        assert t["created_at"].endswith("Z")  # UTC


def test_labels_are_not_exposed_to_the_api(olist, paths, no_baseline):
    rows, _ = generate(olist, paths, no_baseline)
    for t in rows:
        assert not {"topic", "trigger", "severity", "customer_unique_id"} & set(t)


def test_world_end_cuts_the_lifecycle(olist, paths, no_baseline):
    rows, labels = generate(olist, paths, no_baseline)
    both = next(t for t in rows if labels[t["ticket_id"]]["order_id"] == fid("ord_both"))
    end = _parse(both["created_at"]) + timedelta(minutes=10)  # before any agent reply
    rows, labels = generate(olist, paths, dataclasses.replace(no_baseline, sim_end=end))
    both = next(t for t in rows if labels[t["ticket_id"]]["order_id"] == fid("ord_both"))
    assert both["status"] == "new"
    assert len(both["comments"]) == 1
    assert both["solved_at"] is None and both["updated_at"] == both["created_at"]


def test_email_noise_still_normalizes_to_the_customer(olist, paths, cfg):
    noisy = dataclasses.replace(cfg, ticket_baseline_rate=1.0, ticket_email_noise_rate=1.0)
    rows, labels = generate(olist, paths, noisy)
    people = identity.load_identity(paths).customers
    for t in rows:
        person = people[labels[t["ticket_id"]]["customer_unique_id"]]
        assert t["requester_email"] != person.email
        assert canonical_email(t["requester_email"]) == person.email
        assert labels[t["ticket_id"]]["email_noise"] == "true"


def test_generation_is_deterministic(olist, paths, cfg, tmp_path):
    generate(olist, paths, cfg)
    first = (paths.helpdesk / "tickets.jsonl").read_bytes()
    generate(olist, paths, cfg)
    assert (paths.helpdesk / "tickets.jsonl").read_bytes() == first
