"""SCD Type 2 snapshot of Salesforce contacts, run by dbt on a throwaway DuckDB file.

The scenario a CRM produces: a contact is promoted (tier changes, SystemModstamp moves), a
contact is deleted, and a run with no change follows. The snapshot must keep both versions
of the promoted contact with valid_from/valid_to taken from Salesforce's change time, close
the deleted contact, and add nothing when nothing changed.

Runs dbt in-process (dbtRunner); needs dbt packages (`make dbt-deps`), no network or Docker.
Run with: make test-dbt
"""

from datetime import UTC, datetime
from pathlib import Path

import pytest

from generators.config import REPO_ROOT
from ingestion import salesforce
from ingestion.duckdb_io import DuckDBRawLoader, connect
from ingestion.files import write_ndjson_gz
from ingestion.snowflake_io import Extract, TableLoad, Upload

pytestmark = pytest.mark.dbt
DBT_DIR = REPO_ROOT / "dbt"


def contact(cid: str, email: str, tier: str, modstamp: str) -> dict:
    return {
        "attributes": {"type": "Contact"},
        "Id": cid,
        "FirstName": "Ana",
        "LastName": "Silva",
        "Email": email,
        "Tier__c": tier,
        "Account_Manager__c": "Thiago Alves",
        "Customer_Since__c": "2017-09-29",
        "CreatedDate": "2026-12-01T10:00:00.000+0000",
        "LastModifiedDate": modstamp,
        "SystemModstamp": modstamp,
    }


def load_contacts(db: Path, records: list[dict]) -> None:
    """A full reload of RAW.SALESFORCE_CONTACTS, through the real loader."""

    def extract(load_id: str, workdir: Path) -> Extract:
        path = workdir / "contacts-00000.jsonl.gz"
        n = write_ndjson_gz((salesforce.envelope(r) for r in records), path)
        return Extract("json", "x", [Upload(path, path.name)] if n else [], n)

    conn = connect(db)
    try:
        loader = DuckDBRawLoader(conn)
        loader.init()
        loader.run(TableLoad("salesforce", "SALESFORCE_CONTACTS", None), extract)
    finally:
        conn.close()


@pytest.fixture
def dbt(tmp_path, monkeypatch):
    from dbt.cli.main import dbtRunner

    monkeypatch.setenv("DUCKDB_PATH", str(tmp_path / "test.duckdb"))
    if not (DBT_DIR / "dbt_packages").is_dir():
        pytest.skip("dbt packages not installed: run `make dbt-deps`")
    runner = dbtRunner()
    common = [
        "--project-dir",
        str(DBT_DIR),
        "--profiles-dir",
        str(DBT_DIR),
        "--target",
        "duckdb",
        "--target-path",
        str(tmp_path / "target"),
        "--log-path",
        str(tmp_path / "logs"),
    ]

    def run(*args: str) -> None:
        result = runner.invoke([args[0], *common, *args[1:]])
        assert result.success, result.exception

    return run


def snapshot_rows(db: Path) -> list[tuple]:
    conn = connect(db)
    try:
        return conn.execute(
            "SELECT id, payload->>'Tier__c', dbt_valid_from, dbt_valid_to "
            "FROM snapshots.snap_salesforce_contacts ORDER BY id, dbt_valid_from"
        ).fetchall()
    finally:
        conn.close()


def test_snapshot_keeps_history_closes_deletes_and_is_idempotent(dbt, tmp_path):
    db = tmp_path / "test.duckdb"
    t1, t2 = "2026-12-01T10:00:00.000+0000", "2026-12-05T08:30:00.000+0000"

    load_contacts(
        db,
        [
            contact("003A", "ana@example.com", "Gold", t1),
            contact("003B", "bia@example.com", "Silver", t1),
        ],
    )
    dbt("snapshot", "--select", "snap_salesforce_contacts")

    # Ana is promoted to Platinum; Bia's contact is deleted in Salesforce.
    load_contacts(db, [contact("003A", "ana@example.com", "Platinum", t2)])
    dbt("snapshot", "--select", "snap_salesforce_contacts")
    after_change = snapshot_rows(db)

    dbt("snapshot", "--select", "snap_salesforce_contacts")  # nothing changed
    assert snapshot_rows(db) == after_change

    dec1, dec5 = datetime(2026, 12, 1, 10, 0, tzinfo=UTC), datetime(2026, 12, 5, 8, 30, tzinfo=UTC)
    ana = [r for r in after_change if r[0] == "003A"]
    assert ana == [
        ("003A", "Gold", dec1, dec5),  # closed exactly when Salesforce recorded the change
        ("003A", "Platinum", dec5, None),  # current
    ]
    bia = [r for r in after_change if r[0] == "003B"]
    assert len(bia) == 1 and bia[0][1] == "Silver"
    assert bia[0][3] is not None  # hard delete: the current row was closed
    assert bia[0][3] <= datetime.now(UTC)
