"""Marketing exports (daily CSV files) -> Snowflake stage -> MARKETING_* raw tables.

The export contract (from Phase 1): every day has a file for every table, even when it
has no rows. So a missing file is an error, not "no data", and ingestion can tell the two
apart. Before anything is uploaded, each file's header is compared with the raw table's
columns and every row's column count is checked. A platform that renames, adds or drops
a column fails here, loudly, instead of shifting values into the wrong columns (COPY maps
CSV columns by position).

Files land in the stage under the same layout as the export
(marketing/<table>/dt=YYYY-MM-DD/<table>_YYYY-MM-DD.csv); the day in the path becomes the
row's window key. Header-only days are checked but not uploaded: they hold no rows.
"""

from __future__ import annotations

import csv
from pathlib import Path

from ingestion import ddl
from ingestion.snowflake_io import Extract, Upload
from ingestion.windows import Window

SOURCE = "marketing"
TABLES = ("campaigns", "email_events", "email_attributions", "ad_spend")


class ExportContractError(RuntimeError):
    pass


def raw_table(table: str) -> str:
    return f"MARKETING_{table.upper()}"


def daily_file(marketing_dir: Path, table: str, day) -> Path:
    return marketing_dir / table / f"dt={day}" / f"{table}_{day}.csv"


def check_and_count(path: Path, expected: tuple[str, ...]) -> int:
    """Validate the header and every row's width; return the number of data rows."""
    with open(path, newline="", encoding="utf-8") as fh:
        reader = csv.reader(fh)
        header = next(reader, None)
        if header != list(expected):
            raise ExportContractError(f"{path.name}: header {header} != expected {list(expected)}")
        rows = 0
        for line_no, row in enumerate(reader, start=2):
            if len(row) != len(expected):
                raise ExportContractError(
                    f"{path.name} line {line_no}: {len(row)} fields, expected {len(expected)}"
                )
            rows += 1
    return rows


def extract(marketing_dir: Path, table: str, window: Window) -> Extract:
    expected = ddl.data_columns(raw_table(table))
    uploads, rows = [], 0
    for day in window.days():
        path = daily_file(marketing_dir, table, day)
        if not path.exists():
            raise ExportContractError(f"missing export for {table} on {day}: {path}")
        n = check_and_count(path, expected)
        if n:
            uploads.append(Upload(path, f"dt={day}/{path.name}"))
        rows += n
    return Extract("csv", f"marketing/{table}", uploads, rows, csv_columns=expected)
