import dataclasses
from decimal import Decimal

from generators import crm, identity
from generators.common import read_csv
from tests.conftest import fid


def small_cfg(cfg):
    return dataclasses.replace(
        cfg, crm_contact_count=3, crm_tiers=(("Platinum", 1), ("Gold", 2), ("Silver", 3))
    )


def test_spend_excludes_canceled_and_unavailable(olist, cfg):
    spend = crm.lifetime_spend(olist, cfg)
    assert spend[fid("uniq_alice")] == Decimal("176.00")  # 105.00 + 71.00 across 2 orders
    assert spend[fid("uniq_diego")] == Decimal("45.40")  # unavailable order excluded
    assert fid("uniq_elisa") not in spend  # only order was canceled


def test_top_customers_rank_and_tiers(olist, cfg, paths):
    cfg = small_cfg(cfg)
    identity.run(olist, paths, cfg)
    crm.run(olist, paths, cfg)
    rows = list(read_csv(paths.crm / "salesforce_contacts.csv"))
    people = identity.load_identity(paths).customers
    assert [r["Email"] for r in rows] == [
        people[fid("uniq_bruno")].email,  # 1,344.50
        people[fid("uniq_carla")].email,  # 339.80
        people[fid("uniq_alice")].email,  # 176.00
    ]
    assert [r["Tier__c"] for r in rows] == ["Platinum", "Gold", "Silver"]
    alice = rows[2]
    assert alice["Customer_Since__c"] == "2017-03-01"  # first order
    assert alice["MailingCity"] == "Sao Paulo"  # latest order's address, title-cased
    assert alice["Account_Manager__c"] in crm.TERRITORY_REPS["SP"]


def test_ties_are_broken_by_customer_unique_id(olist, cfg, monkeypatch):
    tied = {"b" * 32: Decimal("10"), "a" * 32: Decimal("10"), "c" * 32: Decimal("5")}
    monkeypatch.setattr(crm, "lifetime_spend", lambda *_: tied)
    ranked = crm.top_customers(olist, dataclasses.replace(cfg, crm_contact_count=2))
    assert [uid for uid, _ in ranked] == ["a" * 32, "b" * 32]
