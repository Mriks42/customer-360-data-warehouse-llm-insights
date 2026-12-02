import dataclasses
import re

from generators.common import OlistData, canonical_email, email_sha256
from generators.identity import _claim_email, build_identity, load_identity, write_identity
from tests.conftest import fid

EMAIL_RE = re.compile(r"^[a-z0-9._]+@example\.(com|org|net)$")


def test_same_seed_gives_identical_identity(olist, cfg):
    assert build_identity(olist, cfg) == build_identity(olist, cfg)


def test_different_seed_gives_different_emails(olist, cfg):
    a = build_identity(olist, cfg)
    b = build_identity(olist, dataclasses.replace(cfg, seed=cfg.seed + 1))
    assert [p.email for p in a.customers.values()] != [p.email for p in b.customers.values()]


def test_one_person_per_customer_unique_id_with_unique_canonical_emails(olist, cfg):
    identity = build_identity(olist, cfg)
    assert set(identity.customers) == set(olist.orders_by_customer)  # 5 people, not 7 ids
    emails = [p.email for p in identity.all_people()]
    assert len(emails) == len(set(emails))
    for p in identity.all_people():
        assert p.email == canonical_email(p.email)
        assert EMAIL_RE.match(p.email), p.email  # reserved domains only
        assert p.email_sha256 == email_sha256(p.email)


def test_prospects_and_devices(olist, cfg):
    identity = build_identity(olist, cfg)
    assert len(identity.prospects) == round(cfg.prospect_ratio * 5)
    for uid in identity.customers:
        assert 1 <= len(identity.devices_by_owner[uid]) <= 3
    for pid in identity.prospects:
        assert len(identity.devices_by_owner[pid]) == 1
    device_ids = [d.device_id for ds in identity.devices_by_owner.values() for d in ds]
    assert len(device_ids) == len(set(device_ids))


def test_opt_in_never_after_first_purchase(olist, cfg):
    identity = build_identity(olist, dataclasses.replace(cfg, marketing_opt_in_rate=1.0))
    for uid, person in identity.customers.items():
        assert person.opt_in_at is not None
        assert cfg.sim_start <= person.opt_in_at <= olist.first_purchase_utc(uid)


def test_removing_a_customer_does_not_change_anyone_else(olist, cfg):
    """Per-entity seeding: a customer's identity doesn't depend on who else is in the run."""
    full = build_identity(olist, cfg)
    without_alice = OlistData(
        **{
            **olist.__dict__,
            "orders_by_customer": {
                k: v for k, v in olist.orders_by_customer.items() if k != fid("uniq_alice")
            },
        }
    )
    partial = build_identity(without_alice, cfg)
    for uid, person in partial.customers.items():
        assert person == full.customers[uid]
        assert partial.devices_by_owner[uid] == full.devices_by_owner[uid]


def test_email_collisions_get_deterministic_suffix():
    taken: set[str] = set()
    assert _claim_email("joao.silva", "example.com", taken) == "joao.silva@example.com"
    assert _claim_email("joao.silva", "example.com", taken) == "joao.silva2@example.com"
    assert _claim_email("joao.silva", "example.com", taken) == "joao.silva3@example.com"


def test_write_then_load_round_trips(olist, cfg, paths):
    built = build_identity(olist, cfg)
    write_identity(built, paths)
    assert load_identity(paths) == built
