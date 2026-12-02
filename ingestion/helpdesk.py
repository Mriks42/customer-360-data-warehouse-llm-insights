"""Helpdesk API -> gzip JSON lines extract files.

The client follows the API contract from Phase 1:
- Half-open window: updated_since (inclusive) / updated_before (exclusive), in UTC.
- Keyset cursor pagination: keep requesting next_cursor until has_more is false. The cursor
  encodes the window, so after the first page only the cursor is sent.
- Retries (see ingestion/http.py): 429 waits for Retry-After, 5xx and network errors back
  off exponentially, other 4xx fail immediately.

Each ticket lands as one JSON line: the original ticket in `payload` (comments stay
nested; dbt flattens them), plus the two keys the warehouse filters on.
"""

from __future__ import annotations

from collections.abc import Iterator
from datetime import UTC, date, datetime
from datetime import time as dtime
from pathlib import Path

import httpx

from ingestion.files import write_ndjson_gz
from ingestion.http import HttpSourceError, RetryingGetter
from ingestion.snowflake_io import Extract, Upload, extract_stage_root
from ingestion.windows import Window

SOURCE = "helpdesk"
RAW_TABLE = "HELPDESK_TICKETS"
PAGE_SIZE = 500  # the API's maximum
HelpdeskError = HttpSourceError


class HelpdeskClient:
    def __init__(self, client: httpx.Client, *, page_size: int = PAGE_SIZE, **retry_options):
        self.getter = RetryingGetter(client, **retry_options)
        self.page_size = page_size

    @classmethod
    def from_settings(cls, url: str, token: str, **kwargs) -> HelpdeskClient:
        client = httpx.Client(
            base_url=url,
            headers={"Authorization": f"Bearer {token}"},
            timeout=httpx.Timeout(30.0, connect=5.0),
        )
        return cls(client, **kwargs)

    def iter_tickets(self, since: datetime, before: datetime) -> Iterator[dict]:
        params: dict = {
            "updated_since": since.isoformat().replace("+00:00", "Z"),
            "updated_before": before.isoformat().replace("+00:00", "Z"),
            "limit": self.page_size,
        }
        while True:
            page = self.getter.get_json("/api/v2/tickets", params)
            yield from page["tickets"]
            if not page["has_more"]:
                return
            params = {"cursor": page["next_cursor"], "limit": self.page_size}

    def total_tickets(self) -> int:
        """Ticket count from the API's health endpoint (used by the reconciliation check)."""
        return int(self.getter.get_json("/health")["tickets"])


def utc_midnight(d: date) -> datetime:
    return datetime.combine(d, dtime.min, tzinfo=UTC)


def to_naive_utc(iso: str) -> str:
    """'2017-05-10T12:34:56Z' -> '2017-05-10 12:34:56' (the window key's format)."""
    ts = datetime.fromisoformat(iso.replace("Z", "+00:00")).astimezone(UTC)
    return ts.replace(tzinfo=None).isoformat(sep=" ")


def envelope(ticket: dict) -> dict:
    """One raw row: keys must equal the HELPDESK_TICKETS columns (checked by a test)."""
    return {
        "ticket_id": ticket["ticket_id"],
        "updated_at": ticket["updated_at"],
        "payload": ticket,
        "_window_key": to_naive_utc(ticket["updated_at"]),
    }


def extract(client: HelpdeskClient, window: Window, load_id: str, workdir: Path) -> Extract:
    tickets = client.iter_tickets(utc_midnight(window.start), utc_midnight(window.end))
    path = workdir / "tickets-00000.jsonl.gz"
    rows = write_ndjson_gz((envelope(t) for t in tickets), path)
    uploads = [Upload(path, path.name)] if rows else []
    return Extract("json", extract_stage_root(SOURCE, RAW_TABLE, load_id), uploads, rows)
