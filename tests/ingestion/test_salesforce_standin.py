"""The CI stand-in for the Salesforce org feeds the real extractor the shape the org returns."""

import pytest

from ingestion import salesforce
from ingestion.salesforce_standin import CsvSalesforce, contact_id
from tests.ingestion.fakes import read_jsonl_gz

CSV = (
    "FirstName,LastName,Email,MailingCity,MailingState,Tier__c,Account_Manager__c,"
    "Customer_Since__c\n"
    "Vanessa,Monteiro, VanessaMonteiro@Example.net ,Rio De Janeiro,RJ,Platinum,Thiago Alves,"
    "2017-09-29\n"
    "Nicolas,Campos,nicolas.campos47@example.com,Sao Paulo,SP,Gold,Ana Souza,2017-04-01\n"
)


@pytest.fixture
def standin(tmp_path):
    path = tmp_path / "salesforce_contacts.csv"
    path.write_text(CSV, encoding="utf-8")
    return CsvSalesforce(path)


def test_extract_through_the_real_pipeline(standin, tmp_path):
    ex = salesforce.extract(standin, "lid", tmp_path)
    rows = read_jsonl_gz(ex.uploads[0].local)
    assert ex.rows == 2
    first = rows[0]
    key = "vanessamonteiro@example.net"  # the canonical email, as seed_contacts sets it
    assert first["id"] == contact_id(key) and len(first["id"]) == 18
    assert first["id"].startswith("003")  # Salesforce's key prefix for Contact
    assert first["system_modstamp"] == "2026-12-01T00:00:00+00:00"
    p = first["payload"]
    assert p["Contact_Key__c"] == key
    # State/Country picklists on, as in the project's org: code + name, country BR/Brazil.
    assert (p["MailingStateCode"], p["MailingState"]) == ("RJ", "Rio de Janeiro")
    assert (p["MailingCountryCode"], p["MailingCountry"]) == ("BR", "Brazil")
    assert p["Tier__c"] == "Platinum" and p["Customer_Since__c"] == "2017-09-29"
    assert "attributes" not in p  # envelope() drops the API metadata, as for the real org


def test_answers_only_the_fields_asked_for(standin):
    (rec, _) = standin.query_all_iter("SELECT Id, Email FROM Contact")
    assert set(rec) == {"attributes", "Id", "Email"}
    assert rec["attributes"]["url"].endswith(rec["Id"])


def test_ids_and_timestamps_are_stable_across_runs(standin, tmp_path):
    again = CsvSalesforce(tmp_path / "salesforce_contacts.csv")
    assert again.records == standin.records  # repeated loads look unchanged to the snapshot


def test_rejects_queries_the_pipeline_never_makes(standin):
    with pytest.raises(ValueError, match="only answers"):
        list(standin.query_all_iter("SELECT Id FROM Account"))
