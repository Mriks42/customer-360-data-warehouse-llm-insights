"""Input and output schemas.

Input: the raw event schema is declared, not inferred. Inference would read all 1 GB once
just to guess types, and a guessed schema changes silently when the data does.

Output: built from ingestion/sql/raw_tables.sql, the same contract the Phase 2 loaders use.
Spark writes exactly the raw table's columns, in order, with matching types, so COPY INTO
(which matches Parquet columns to table columns by name) can't quietly load NULLs.
"""

from __future__ import annotations

import re

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    ArrayType,
    BooleanType,
    DataType,
    DateType,
    DecimalType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from ingestion import ddl

SESSIONS_TABLE = "USAGE_SESSIONS"
DAILY_TABLE = "USAGE_CUSTOMER_DAILY"

# Every field the generator can emit (generators/usage_logs.py). Only event_id, event_ts,
# device_id, platform, event_type and page_url are always present; the rest depend on the
# event type (user_hash only on `login`, order_id only on `purchase`, utm_* only on a
# session's landing event).
EVENT_SCHEMA = StructType(
    [
        StructField("event_id", StringType()),
        StructField("event_ts", TimestampType()),
        StructField("device_id", StringType()),
        StructField("platform", StringType()),
        StructField("event_type", StringType()),
        StructField("page_url", StringType()),
        StructField("product_id", StringType()),
        StructField("search_query", StringType()),
        StructField("user_hash", StringType()),
        StructField("order_id", StringType()),
        StructField("utm_source", StringType()),
        StructField("utm_medium", StringType()),
        StructField("utm_campaign", StringType()),
    ]
)
# The generator writes '2017-10-02T13:56:33.123Z': always milliseconds, always UTC ('Z').
EVENT_TS_FORMAT = "yyyy-MM-dd'T'HH:mm:ss.SSSXXX"

_NUMBER = re.compile(r"NUMBER\((\d+), (\d+)\)")


def spark_type(snowflake_type: str) -> DataType:
    t = snowflake_type.upper()
    if t.startswith("VARCHAR"):
        return StringType()
    if t == "DATE":
        return DateType()
    if t == "TIMESTAMP_TZ":
        return TimestampType()  # an instant; Parquet stores it as UTC microseconds
    if t == "BOOLEAN":
        return BooleanType()
    if t == "ARRAY":
        return ArrayType(StringType())
    if m := _NUMBER.fullmatch(t):
        precision, scale = int(m[1]), int(m[2])
        return LongType() if scale == 0 else DecimalType(precision, scale)
    raise ValueError(f"no Spark mapping for Snowflake type {snowflake_type}")


def output_columns(table: str) -> list[tuple[str, DataType]]:
    """(column, Spark type) for what Spark writes: the data columns, plus _window_key on
    incremental tables. _LOAD_ID and _LOADED_AT are filled by the loader in Snowflake."""
    return [
        (c.lower(), spark_type(t))
        for c, t in ddl.columns(table)
        if not c.startswith("_") or c == "_WINDOW_KEY"
    ]


def output_schema(table: str) -> StructType:
    """The Spark schema of what we write; used to read our own output back without
    inference (inference fails on a folder that has only empty days)."""
    return StructType([StructField(name, dtype) for name, dtype in output_columns(table)])


def to_contract(df: DataFrame, table: str) -> DataFrame:
    """Select exactly the table's columns, in DDL order, cast to the DDL's types.

    A missing column raises here (AnalysisException), before anything is written.
    """
    return df.select([F.col(name).cast(dtype).alias(name) for name, dtype in output_columns(table)])
