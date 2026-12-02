"""A fake Snowflake connection that records SQL and returns scripted results.

It lets the loader's transaction logic be tested without a Snowflake account: which
statements run, in which order, inside or outside the transaction, and what happens when
counts disagree. The real SQL is exercised by the Snowflake integration tests.
"""

from __future__ import annotations

import gzip
import json
import re
from dataclasses import dataclass, field
from pathlib import Path


def read_jsonl_gz(path: Path) -> list[dict]:
    with gzip.open(path, "rt", encoding="utf-8") as fh:
        return [json.loads(line) for line in fh]


@dataclass
class FakeCursor:
    conn: FakeConnection
    description: list[tuple] = field(default_factory=list)
    rowcount: int = -1
    _rows: list[tuple] = field(default_factory=list)

    def execute(self, sql: str, params=None):
        sql = " ".join(sql.split())
        self.conn.statements.append((sql, params))
        verb = sql.split()[0].upper()
        if self.conn.fail_on and re.search(self.conn.fail_on, sql):
            raise RuntimeError(f"simulated failure on: {sql[:60]}")
        if verb == "PUT":
            self._rows = [("f", "f", 1, 1, "NONE", "NONE", self.conn.put_status, "")]
        elif verb == "COPY":
            n = self.conn.copy_rows.pop(0) if self.conn.copy_rows else 0
            self.description = [("file",), ("status",), ("rows_parsed",), ("rows_loaded",)]
            self._rows = [("f", "LOADED", n, n)]
        elif verb == "DELETE":
            self.rowcount = self.conn.delete_rowcount
        elif verb == "INSERT" and "SELECT * FROM" in sql:
            scripted = self.conn.insert_rowcounts
            self.rowcount = scripted.pop(0) if scripted else self.conn.insert_rowcount
        elif verb == "LIST":
            self._rows = list(self.conn.list_rows)
        return self

    def fetchall(self):
        return self._rows

    def fetchone(self):
        return self._rows[0] if self._rows else None

    def close(self):
        pass


@dataclass
class FakeConnection:
    copy_rows: list[int] = field(default_factory=list)
    insert_rowcount: int = 0
    insert_rowcounts: list[int] = field(default_factory=list)  # per INSERT, in order (optional)
    delete_rowcount: int = 0
    put_status: str = "UPLOADED"
    fail_on: str | None = None  # regex: raise when a statement matches
    list_rows: list[tuple] = field(default_factory=list)
    statements: list[tuple[str, object]] = field(default_factory=list)

    def cursor(self) -> FakeCursor:
        return FakeCursor(self)

    def verbs(self) -> list[str]:
        """First word of each statement, e.g. ['ALTER', 'INSERT', 'CREATE', 'PUT', ...]."""
        return [s.split()[0].upper() for s, _ in self.statements]

    def sql(self, starts_with: str) -> list[str]:
        return [s for s, _ in self.statements if s.upper().startswith(starts_with.upper())]
