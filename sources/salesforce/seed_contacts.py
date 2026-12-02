"""Seed the Salesforce org with the 1,000 generated contacts (source setup, run once).

This plays the role of "the CRM already holds these customers": it writes Phase 1's
data/generated/crm/salesforce_contacts.csv into the Developer Edition org. Ingestion
(ingestion/salesforce.py) then reads them back like any CRM extract.

- Bulk API 2.0 upsert matched on Contact_Key__c (an External ID holding the lowercased
  email). Re-running updates the same 1,000 contacts and never creates duplicates.
  Salesforce only upserts on an External ID field, and the standard Email field can't be
  one, so the key needs its own field.
- State and Country picklists: when the org has them enabled, Salesforce rejects free-text
  states without a country, so the script sends MailingCountryCode=BR plus
  MailingStateCode (Brazilian state codes like RJ). Otherwise it sends the text fields.
- Storage: ~2 KB per contact, so 1,000 contacts use ~2 MB of the org's 5 MB.

Run:  uv run --env-file .env python -m sources.salesforce.seed_contacts
"""

from __future__ import annotations

import argparse
import csv
import sys
from pathlib import Path
from typing import Any

from generators.common import canonical_email
from generators.config import default_paths
from ingestion.config import SalesforceSettings
from ingestion.salesforce import connect, contact_field_names

EXTERNAL_ID = "Contact_Key__c"


def build_records(csv_path: Path, use_picklists: bool) -> list[dict[str, str]]:
    with open(csv_path, newline="", encoding="utf-8") as fh:
        rows = list(csv.DictReader(fh))
    records = []
    for row in rows:
        rec = {k: v for k, v in row.items() if k != "MailingState"}
        if use_picklists:
            rec |= {"MailingCountryCode": "BR", "MailingStateCode": row["MailingState"]}
        else:
            rec |= {"MailingCountry": "Brazil", "MailingState": row["MailingState"]}
        rec[EXTERNAL_ID] = canonical_email(row["Email"])
        records.append(rec)
    keys = [r[EXTERNAL_ID] for r in records]
    if len(set(keys)) != len(keys):
        raise ValueError("duplicate Contact_Key__c values in the CRM file")
    return records


def seed(sf: Any, records: list[dict[str, str]]) -> int:
    """Upsert; raise with Salesforce's own error messages if any record fails."""
    results = sf.bulk2.Contact.upsert(records=records, external_id_field=EXTERNAL_ID)
    processed = sum(int(r["numberRecordsProcessed"]) for r in results)
    failed = sum(int(r["numberRecordsFailed"]) for r in results)
    if failed:
        lines: list[str] = []
        for r in results:
            if int(r["numberRecordsFailed"]):
                # CSV with sf__Id, sf__Error, then the submitted fields
                lines += sf.bulk2.Contact.get_failed_records(r["job_id"]).splitlines()[:6]
        raise RuntimeError(f"{failed} of {processed} contacts failed:\n" + "\n".join(lines))
    return processed


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--csv", type=Path, default=default_paths().crm / "salesforce_contacts.csv")
    args = parser.parse_args(argv)

    sf = connect(SalesforceSettings.from_env())
    fields = contact_field_names(sf)
    missing = {EXTERNAL_ID, "Tier__c", "Account_Manager__c", "Customer_Since__c"} - fields
    if missing:
        print(f"Missing custom fields on Contact: {sorted(missing)}", file=sys.stderr)
        return 1
    use_picklists = "MailingStateCode" in fields
    records = build_records(args.csv, use_picklists)
    print(f"Upserting {len(records):,} contacts (state/country picklists: {use_picklists})...")
    processed = seed(sf, records)
    total = sf.query(f"SELECT COUNT() FROM Contact WHERE {EXTERNAL_ID} != null")["totalSize"]
    print(f"Upserted {processed:,}; contacts with a {EXTERNAL_ID} in the org: {total:,}")
    return 0 if total == len(records) else 1


if __name__ == "__main__":
    sys.exit(main())
