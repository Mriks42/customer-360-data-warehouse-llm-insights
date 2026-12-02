"""Read raw table definitions from sql/raw_tables.sql: the one place raw columns are defined.

Extractors use it so the DDL is the contract. Postgres extracts SELECT exactly these
columns, Parquet files are written with these types, and CSV headers must match. If a source
renames or drops a column, extraction fails loudly instead of COPY quietly loading NULLs.
"""

from __future__ import annotations

import re
from functools import cache
from pathlib import Path

DDL_PATH = Path(__file__).parent / "sql" / "raw_tables.sql"
_TABLE = re.compile(r"^CREATE TABLE IF NOT EXISTS (\w+) \(\n(.*?)\n\);", re.M | re.S)


@cache
def raw_tables(path: Path = DDL_PATH) -> dict[str, tuple[tuple[str, str], ...]]:
    """{TABLE: ((COLUMN, TYPE), ...)} in declaration order."""
    tables = {}
    for name, body in _TABLE.findall(path.read_text()):
        cols = []
        for line in body.splitlines():
            line = line.strip().rstrip(",")
            if line and not line.startswith("--"):
                col, typ = line.split(None, 1)
                cols.append((col, typ))
        tables[name] = tuple(cols)
    return tables


def columns(table: str) -> tuple[tuple[str, str], ...]:
    try:
        return raw_tables()[table.upper()]
    except KeyError:
        raise KeyError(f"{table} is not defined in {DDL_PATH.name}") from None


def data_columns(table: str) -> tuple[str, ...]:
    """Source columns, lowercase, without our metadata columns (those start with '_')."""
    return tuple(c.lower() for c, _ in columns(table) if not c.startswith("_"))


def has_window_key(table: str) -> bool:
    return any(c == "_WINDOW_KEY" for c, _ in columns(table))
