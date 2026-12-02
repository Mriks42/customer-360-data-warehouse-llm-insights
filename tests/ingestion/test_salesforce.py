"""Salesforce seed and extract against a fake simple_salesforce object (no org needed)."""

from types import SimpleNamespace

import pytest

from ingestion import ddl, salesforce
from sources.salesforce import seed_contacts
from tests.ingestion.fakes import read_jsonl_gz

CSV = """\
FirstName,LastName,Email,MailingCity,MailingState,Tier__c,Account_Manager__c,Customer_Since__c
Vanessa,Monteiro,VanessaMonteiro@Example.net,Rio De Janeiro,RJ,Platinum,Thiago Alves,2017-09-29
Nicolas,Campos,nicolas.campos47@example.com,Araruama,RJ,Gold,Thiago Alves,2017-04-01
"""

RECORD = {
    "attributes": {"type": "Contact", "url": "/services/data/v59.0/sobjects/Contact/003x"},
    "Id": "003xx000004TmiQAAS",
    "FirstName": "Vanessa",
    "Email": "vanessamonteiro@example.net",
    "Tier__c": "Platinum",
    "SystemModstamp": "2026-12-01T10:15:30.000+0000",
}

ALL_FIELDS = {*salesforce.BASE_FIELDS}


class FakeBulk2Contact:
    def __init__(self, failed: int = 0):
        self.failed, self.calls = failed, []

    def upsert(self, records, external_id_field):
        self.calls.append((records, external_id_field))
        return [
            {
                "numberRecordsProcessed": len(records),
                "numberRecordsFailed": self.failed,
                "job_id": "750x",
            }
        ]

    def get_failed_records(self, job_id):
        return '"sf__Id","sf__Error",Email\n"","FIELD_INTEGRITY_EXCEPTION:bad state",x@example.com'


def fake_sf(fields=ALL_FIELDS, records=(RECORD,), failed=0):
    return SimpleNamespace(
        Contact=SimpleNamespace(describe=lambda: {"fields": [{"name": f} for f in fields]}),
        bulk2=SimpleNamespace(Contact=FakeBulk2Contact(failed)),
        query_all_iter=lambda q: iter(records),
        query=lambda q: {"totalSize": len(records)},
    )


@pytest.fixture
def crm_csv(tmp_path):
    p = tmp_path / "salesforce_contacts.csv"
    p.write_text(CSV)
    return p


def test_contact_key_is_the_canonical_email_and_unique(crm_csv):
    recs = seed_contacts.build_records(crm_csv, use_picklists=False)
    assert [r["Contact_Key__c"] for r in recs] == [
        "vanessamonteiro@example.net",
        "nicolas.campos47@example.com",
    ]
    assert recs[0]["Email"] == "VanessaMonteiro@Example.net"  # the CRM keeps what it was given


def test_text_state_fields_when_picklists_are_off(crm_csv):
    rec = seed_contacts.build_records(crm_csv, use_picklists=False)[0]
    assert (rec["MailingState"], rec["MailingCountry"]) == ("RJ", "Brazil")
    assert "MailingStateCode" not in rec


def test_state_codes_when_picklists_are_on(crm_csv):
    rec = seed_contacts.build_records(crm_csv, use_picklists=True)[0]
    assert (rec["MailingStateCode"], rec["MailingCountryCode"]) == ("RJ", "BR")
    assert "MailingState" not in rec


def test_duplicate_keys_are_rejected(tmp_path):
    p = tmp_path / "dup.csv"
    lines = CSV.splitlines()
    p.write_text(
        "\n".join(
            [
                *lines,
                lines[1].replace("VanessaMonteiro@Example.net", "vanessamonteiro@example.net "),
            ]
        )
    )
    with pytest.raises(ValueError, match="duplicate"):
        seed_contacts.build_records(p, use_picklists=False)


def test_seed_upserts_on_the_external_id(crm_csv):
    sf = fake_sf()
    assert seed_contacts.seed(sf, seed_contacts.build_records(crm_csv, False)) == 2
    [(records, ext_id)] = sf.bulk2.Contact.calls
    assert ext_id == "Contact_Key__c" and len(records) == 2


def test_seed_failures_surface_salesforces_error_message(crm_csv):
    sf = fake_sf(failed=1)
    with pytest.raises(RuntimeError, match="FIELD_INTEGRITY_EXCEPTION:bad state"):
        seed_contacts.seed(sf, seed_contacts.build_records(crm_csv, False))


def test_soql_adds_picklist_code_fields_only_when_they_exist():
    assert "MailingStateCode" not in salesforce.soql(ALL_FIELDS)
    assert "MailingStateCode, MailingCountryCode" in salesforce.soql(
        ALL_FIELDS | set(salesforce.PICKLIST_FIELDS)
    )


def test_soql_fails_clearly_when_custom_fields_are_missing():
    with pytest.raises(RuntimeError, match="Tier__c"):
        salesforce.soql(ALL_FIELDS - {"Tier__c"})


def test_envelope_drops_api_metadata_and_normalises_the_timestamp():
    env = salesforce.envelope(RECORD)
    raw_cols = [
        c.lower()
        for c, _ in ddl.columns("SALESFORCE_CONTACTS")
        if c not in ("_LOAD_ID", "_LOADED_AT")
    ]
    assert list(env) == raw_cols
    assert "attributes" not in env["payload"] and env["payload"]["Tier__c"] == "Platinum"
    assert env["system_modstamp"] == "2026-12-01T10:15:30+00:00"


def test_extract_writes_every_contact(tmp_path):
    ex = salesforce.extract(fake_sf(records=[RECORD, RECORD | {"Id": "003b"}]), "lid", tmp_path)
    lines = read_jsonl_gz(ex.uploads[0].local)
    assert ex.rows == 2 and [x["id"] for x in lines] == ["003xx000004TmiQAAS", "003b"]
