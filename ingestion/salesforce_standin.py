"""A stand-in for the Salesforce org, for where the org can't be reached: CI.

CI runs on every pull request, including ones from forks, which get no secrets, and it
shouldn't depend on a real CRM being up. The stand-in answers the only two calls ingestion
makes to the org, `Contact.describe()` and `query_all_iter(soql)`, from the generated
contacts file (data/generated/crm/salesforce_contacts.csv), shaped the way this project's
org returns those contacts after `make seed-salesforce`:

- the same field mapping as the seeding script (seed_contacts.build_records): the key
  Contact_Key__c = canonical email; state/country picklists on, so MailingStateCode holds
  the code (RJ), MailingState the state's name as the org spells it, and the country is
  BR / Brazil
- Id = "003" (Salesforce's key prefix for Contact) + 15 characters derived from the key,
  so ids are stable across runs
- CreatedDate, LastModifiedDate and SystemModstamp are fixed, so repeated loads look
  unchanged to the SCD Type 2 snapshot, as the real org does when nobody edits a contact

Everything after the client is the real pipeline: salesforce.extract builds the SOQL from
describe(), envelope() shapes the raw row, and the loader lands it.
"""

from __future__ import annotations

import hashlib
import re
from collections.abc import Iterator
from pathlib import Path

from generators.config import default_paths
from ingestion.salesforce import BASE_FIELDS, PICKLIST_FIELDS
from sources.salesforce.seed_contacts import build_records

FIXED_TIMESTAMP = "2026-12-01T00:00:00.000+0000"  # the day the real org was seeded
API_VERSION = "v59.0"

# Brazilian states as the org's State picklist names them. 26 were checked against the
# org's own contacts (RAW.SALESFORCE_CONTACTS, MailingStateCode -> MailingState: all
# identical); RR (Roraima) has no contact in the org, so its spelling is unverified.
STATE_NAMES = {
    "AC": "Acre",
    "AL": "Alagoas",
    "AM": "Amazonas",
    "AP": "Amapá",
    "BA": "Bahia",
    "CE": "Ceará",
    "DF": "Distrito Federal",
    "ES": "Espírito Santo",
    "GO": "Goiás",
    "MA": "Maranhão",
    "MG": "Minas Gerais",
    "MS": "Mato Grosso do Sul",
    "MT": "Mato Grosso",
    "PA": "Pará",
    "PB": "Paraíba",
    "PE": "Pernambuco",
    "PI": "Piauí",
    "PR": "Paraná",
    "RJ": "Rio de Janeiro",
    "RN": "Rio Grande do Norte",
    "RO": "Rondônia",
    "RR": "Roraima",
    "RS": "Rio Grande do Sul",
    "SC": "Santa Catarina",
    "SE": "Sergipe",
    "SP": "São Paulo",
    "TO": "Tocantins",
}

_SELECT = re.compile(r"^SELECT (?P<fields>.+) FROM Contact$")


def contact_id(contact_key: str) -> str:
    return "003" + hashlib.sha256(contact_key.encode()).hexdigest()[:15].upper()


def api_record(seeded: dict[str, str]) -> dict[str, object]:
    """One contact as the org stores it: the seeded fields plus what Salesforce adds."""
    cid = contact_id(seeded["Contact_Key__c"])
    return {
        **seeded,
        "Id": cid,
        "MailingState": STATE_NAMES[seeded["MailingStateCode"]],
        "MailingCountry": "Brazil",
        "CreatedDate": FIXED_TIMESTAMP,
        "LastModifiedDate": FIXED_TIMESTAMP,
        "SystemModstamp": FIXED_TIMESTAMP,
    }


class _ContactObject:
    def describe(self) -> dict:
        return {"fields": [{"name": f} for f in (*BASE_FIELDS, *PICKLIST_FIELDS)]}


class CsvSalesforce:
    """Duck-types the part of simple_salesforce.Salesforce that ingestion uses."""

    def __init__(self, csv_path: Path):
        self.records = [api_record(r) for r in build_records(csv_path, use_picklists=True)]
        self.Contact = _ContactObject()

    @classmethod
    def from_generated(cls) -> CsvSalesforce:
        return cls(default_paths().crm / "salesforce_contacts.csv")

    def query_all_iter(self, soql: str) -> Iterator[dict]:
        match = _SELECT.match(soql)
        if not match:
            raise ValueError(f"the stand-in only answers 'SELECT ... FROM Contact': {soql!r}")
        fields = [f.strip() for f in match["fields"].split(",")]
        for rec in self.records:
            url = f"/services/data/{API_VERSION}/sobjects/Contact/{rec['Id']}"
            yield {"attributes": {"type": "Contact", "url": url}} | {f: rec.get(f) for f in fields}
