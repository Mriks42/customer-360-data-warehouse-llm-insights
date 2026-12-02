"""Where the Spark job reads and writes. No pyspark import, so the Snowflake loader
(ingestion/usage_features.py) can use it without starting Spark."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from pathlib import Path

from generators.config import default_paths


@dataclass(frozen=True)
class SparkPaths:
    usage_logs: Path  # input: raw partitions dt=<UTC day>/
    output: Path

    @property
    def sessions(self) -> Path:
        """Sessions, partitioned by São Paulo day: usage_sessions/dt=<activity_date>/."""
        return self.output / "usage_sessions"

    @property
    def daily(self) -> Path:
        return self.output / "usage_customer_daily"

    def session_day(self, day: date) -> Path:
        return self.sessions / f"dt={day}"


def default_spark_paths() -> SparkPaths:
    paths = default_paths()
    return SparkPaths(usage_logs=paths.usage_logs, output=paths.data / "spark")
