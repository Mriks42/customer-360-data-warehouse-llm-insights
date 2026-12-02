"""Extract file writers shared by the JSON sources (helpdesk, Salesforce, FX)."""

from __future__ import annotations

import gzip
import json
from collections.abc import Iterable
from pathlib import Path


def write_ndjson_gz(records: Iterable[dict], path: Path) -> int:
    """Write gzip JSON lines; returns the row count. Leaves no file behind when there are none."""
    rows = 0
    with gzip.open(path, "wt", encoding="utf-8") as fh:
        for rec in records:
            fh.write(json.dumps(rec, ensure_ascii=False, separators=(",", ":")) + "\n")
            rows += 1
    if rows == 0:
        path.unlink()
    return rows
