"""Salesforce Contacts -> gzip JSON lines extract (full reload).

Login: OAuth 2.0 client credentials through an External Client App that runs as one
Salesforce user. The pipeline holds a consumer key and secret (revocable, scoped to the
app), never a user password. simple_salesforce uses this flow when it gets a consumer key,
a consumer secret and a My Domain, with no username.

Full reload, not incremental: about 1,000 rows, and a full snapshot also reflects deleted
contacts, which an incremental "changed since" query would miss. dbt snapshots (Phase 4)
build the change history on top of it.

The raw row keeps the record as Salesforce returned it (`payload`, minus the API's
`attributes` metadata), plus Id and SystemModstamp as columns. SystemModstamp also moves on
system changes, not only user edits (LastModifiedDate), which makes it the right change
marker.
"""

from __future__ import annotations

from datetime import datetime
from pathlib import Path
from typing import Any

from ingestion.config import SalesforceSettings
from ingestion.files import write_ndjson_gz
from ingestion.snowflake_io import Extract, Upload, extract_stage_root

SOURCE = "salesforce"
RAW_TABLE = "SALESFORCE_CONTACTS"
BASE_FIELDS = (
    "Id",
    "FirstName",
    "LastName",
    "Email",
    "MailingCity",
    "MailingState",
    "MailingCountry",
    "Tier__c",
    "Account_Manager__c",
    "Customer_Since__c",
    "Contact_Key__c",
    "CreatedDate",
    "LastModifiedDate",
    "SystemModstamp",
)
# Exist only when the org has State and Country/Territory Picklists enabled.
PICKLIST_FIELDS = ("MailingStateCode", "MailingCountryCode")


def connect(settings: SalesforceSettings) -> Any:
    from simple_salesforce import Salesforce

    return Salesforce(
        consumer_key=settings.consumer_key,
        consumer_secret=settings.consumer_secret,
        domain=settings.domain,
    )


def contact_field_names(sf: Any) -> set[str]:
    return {f["name"] for f in sf.Contact.describe()["fields"]}


def soql(available: set[str]) -> str:
    fields = [*BASE_FIELDS, *(f for f in PICKLIST_FIELDS if f in available)]
    missing = [f for f in BASE_FIELDS if f not in available]
    if missing:
        raise RuntimeError(f"Contact fields missing in Salesforce (see Phase 2 setup): {missing}")
    return f"SELECT {', '.join(fields)} FROM Contact"


def to_iso(sf_timestamp: str) -> str:
    """'2026-12-01T10:15:30.000+0000' -> '2026-12-01T10:15:30+00:00' (unambiguous ISO 8601)."""
    return datetime.strptime(sf_timestamp, "%Y-%m-%dT%H:%M:%S.%f%z").isoformat()


def envelope(record: dict) -> dict:
    payload = {k: v for k, v in record.items() if k != "attributes"}
    return {
        "id": record["Id"],
        "system_modstamp": to_iso(record["SystemModstamp"]),
        "payload": payload,
    }


def extract(sf: Any, load_id: str, workdir: Path) -> Extract:
    records = sf.query_all_iter(soql(contact_field_names(sf)))
    path = workdir / "contacts-00000.jsonl.gz"
    rows = write_ndjson_gz((envelope(r) for r in records), path)
    uploads = [Upload(path, path.name)] if rows else []
    return Extract("json", extract_stage_root(SOURCE, RAW_TABLE, load_id), uploads, rows)


def count_contacts(sf: Any) -> int:
    return int(sf.query("SELECT COUNT() FROM Contact")["totalSize"])
