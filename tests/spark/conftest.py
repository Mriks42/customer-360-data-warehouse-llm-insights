"""One local SparkSession for all Spark tests (starting a JVM takes a few seconds), plus the
hand-made fixture written to disk once."""

from __future__ import annotations

from pathlib import Path

import pytest
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import TimestampType

from spark.paths import SparkPaths
from spark.session import build_spark
from tests.spark import fixture_events as fx


@pytest.fixture(scope="session")
def spark():
    session = build_spark(
        app_name="c360-tests", master="local[2]", driver_memory="1g", shuffle_partitions=2, ui=False
    )
    yield session
    session.stop()


@pytest.fixture(scope="session")
def usage_dir(tmp_path_factory) -> Path:
    return fx.write_events(tmp_path_factory.mktemp("usage_logs"), fx.EVENTS, fx.HISTORY)


@pytest.fixture
def spark_paths(usage_dir: Path, tmp_path: Path) -> SparkPaths:
    """Fixture input, and a fresh output folder per test."""
    return SparkPaths(usage_logs=usage_dir, output=tmp_path / "spark")


def rows(df: DataFrame, order_by: tuple[str, ...] = ()) -> list[dict]:
    """Collect as dicts, with timestamps formatted as UTC strings *in Spark*: collect() would
    convert them to the laptop's local time zone."""
    cols = [
        F.date_format(f.name, "yyyy-MM-dd HH:mm:ss.SSS").alias(f.name)
        if isinstance(f.dataType, TimestampType)
        else F.col(f.name)
        for f in df.schema.fields
    ]
    out = df.select(cols)
    if order_by:
        out = out.orderBy(*order_by)
    return [r.asDict(recursive=True) for r in out.collect()]
