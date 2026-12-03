"""Phase 4: the same dbt models give the same tables on DuckDB and on Snowflake.

Both targets read identical RAW tables (DuckDB's are built by the same extractors), so
every model should come out identical. Comparing every row across two engines is costly,
so each table gets a fingerprint computed inside each engine, column by column:

    every column       non-null count
    numbers            SUM               (exact for decimals; floats within 1e-9 relative)
    booleans           number of TRUEs
    dates, timestamps  MIN, MAX, and the SUM of epoch seconds (any shifted row changes it,
                       e.g. a time-zone conversion that differs between engines)
    text               COUNT(DISTINCT) and SUM(LENGTH)
plus the row count. Fingerprints that match on every column make a mismatch very unlikely;
any difference names the table and column to look at. Load metadata (columns starting with
"_", e.g. _loaded_at) is skipped: it records when each engine's copy was loaded.

Run after `make dbt-build-duckdb` and `make dbt-build-snowflake`:
    uv run --env-file .env python -m scripts.check_dbt_parity
"""

from __future__ import annotations

import math
import sys
from datetime import date, datetime
from decimal import Decimal

import duckdb

from ingestion.config import SnowflakeSettings
from ingestion.duckdb_io import default_path
from ingestion.snowflake_io import connect as snowflake_connect

SCHEMAS = ("staging", "intermediate", "marts")
NUMERIC = (
    "TINYINT",
    "SMALLINT",
    "INTEGER",
    "BIGINT",
    "HUGEINT",
    "DECIMAL",
    "DOUBLE",
    "FLOAT",
    "UBIGINT",
    "UINTEGER",
)
SKIP_TYPES = ("JSON",)  # semi-structured payloads: compared through the columns parsed from them


def kind(duckdb_type: str) -> str:
    t = duckdb_type.upper()
    if t.startswith(NUMERIC):
        return "number"
    if t == "BOOLEAN":
        return "boolean"
    if t == "DATE" or t.startswith("TIMESTAMP"):
        return "time"
    if t.startswith(SKIP_TYPES) or t.endswith("[]"):
        return "skip"
    return "text"


def aggregates(col: str, k: str, engine: str) -> list[tuple[str, str]]:
    """(label, SQL) pairs for one column, in the given engine's dialect."""
    c = f'"{col}"' if engine == "duckdb" else col
    out = [(f"{col}:count", f"count({c})")]
    if k == "number":
        out.append((f"{col}:sum", f"sum({c})"))
    elif k == "boolean":
        out.append((f"{col}:true", f"sum(case when {c} then 1 else 0 end)"))
    elif k == "time":
        epoch = f"epoch({c})" if engine == "duckdb" else f"date_part(epoch_second, {c})"
        out += [
            (f"{col}:min", f"min({c})"),
            (f"{col}:max", f"max({c})"),
            (f"{col}:epoch_sum", f"sum({epoch})"),
        ]
    elif k == "text":
        out += [
            (f"{col}:distinct", f"count(distinct {c})"),
            (f"{col}:length_sum", f"sum(length({c}))"),
        ]
    return out


def tables(duck: duckdb.DuckDBPyConnection) -> dict[str, list[tuple[str, str]]]:
    """{schema.table: [(column, kind)]} for every model dbt built (views and tables)."""
    rows = duck.execute(
        "select table_schema, table_name, column_name, data_type from information_schema.columns "
        f"where table_schema in {SCHEMAS} order by table_schema, table_name, ordinal_position"
    ).fetchall()
    out: dict[str, list[tuple[str, str]]] = {}
    for schema, table, col, typ in rows:
        if col.startswith("_"):
            continue
        out.setdefault(f"{schema}.{table}", []).append((col, kind(typ)))
    return out


def fingerprint(run, table: str, cols: list[tuple[str, str]], engine: str) -> dict[str, object]:
    pairs = [("rows", "count(*)")]
    for col, k in cols:
        pairs += aggregates(col, k, engine)
    sql = f"select {', '.join(expr for _, expr in pairs)} from {table}"
    values = run(sql)
    return dict(zip([label for label, _ in pairs], values, strict=True))


def same(a: object, b: object) -> bool:
    if a is None or b is None:
        return a is None and b is None
    if isinstance(a, datetime) and isinstance(b, datetime):
        return a.replace(tzinfo=None) == b.replace(tzinfo=None)
    if isinstance(a, date) and isinstance(b, date):
        return a == b
    if isinstance(a, (int, float, Decimal)) and isinstance(b, (int, float, Decimal)):
        if isinstance(a, (int, Decimal)) and isinstance(b, (int, Decimal)):
            return Decimal(a) == Decimal(b)
        return math.isclose(float(a), float(b), rel_tol=1e-9, abs_tol=1e-6)
    return a == b


def main() -> int:
    duck = duckdb.connect(str(default_path()), read_only=True)
    duck.execute("SET TimeZone = 'UTC'")
    snow = snowflake_connect(SnowflakeSettings.dbt_from_env())
    snow.cursor().execute("ALTER SESSION SET QUERY_TAG = 'c360:check_dbt_parity'")

    def run_duck(sql: str) -> tuple:
        return duck.execute(sql).fetchone()

    def run_snow(sql: str) -> tuple:
        cur = snow.cursor()
        cur.execute(sql)
        return cur.fetchone()

    failures = 0
    models = tables(duck)
    print(f"Comparing {len(models)} dbt models: DuckDB ({default_path().name}) vs Snowflake")
    for table, cols in models.items():
        d = fingerprint(run_duck, table, cols, "duckdb")
        s = fingerprint(run_snow, table, cols, "snowflake")
        diffs = [k for k in d if not same(d[k], s[k])]
        status = "PASS" if not diffs else "FAIL"
        failures += bool(diffs)
        print(f"  {status}  {table:<48} rows={d['rows']:>10,}  measures={len(d):>3}")
        for k in diffs[:10]:
            print(f"          {k}: duckdb={d[k]!r} snowflake={s[k]!r}")
    snow.close()
    print(f"\n{len(models) - failures}/{len(models)} models identical on both engines")
    return 0 if failures == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
