"""Build the SparkSession. Every setting here is a decision, so each one says why.

Spark runs in local mode: the driver and executors are threads in one JVM, started by this
Python process. Twenty million events fit comfortably on a laptop, and local mode needs no
cluster, so CLAUDE.md's "run in local mode" is the right size for the data.
"""

from __future__ import annotations

import os
import shutil
import subprocess
from pathlib import Path

JAVA_VERSION = "21"
# Homebrew's keg-only JDK (brew install openjdk@21) isn't on PATH, so look for it explicitly.
_HOMEBREW_JDK = Path("/opt/homebrew/opt/openjdk@21/libexec/openjdk.jdk/Contents/Home")


class JavaNotFoundError(RuntimeError):
    pass


def find_java_home() -> str:
    """JAVA_HOME if set; else Homebrew's openjdk@21; else macOS's java_home; else `java` on PATH.

    Spark 4.3 supports Java 17, 21 and 25. We standardize on 21 (README, Phase 3).
    """
    if os.environ.get("JAVA_HOME"):
        return os.environ["JAVA_HOME"]
    if (_HOMEBREW_JDK / "bin" / "java").exists():
        return str(_HOMEBREW_JDK)
    if Path("/usr/libexec/java_home").exists():
        found = subprocess.run(
            ["/usr/libexec/java_home", "-v", JAVA_VERSION], capture_output=True, text=True
        )
        if found.returncode == 0 and found.stdout.strip():
            return found.stdout.strip()
    java = shutil.which("java")
    if java:
        return str(Path(java).resolve().parents[1])
    raise JavaNotFoundError(
        f"No Java runtime found. Install JDK {JAVA_VERSION} (macOS: brew install "
        f"openjdk@{JAVA_VERSION}) or set JAVA_HOME."
    )


def build_spark(
    app_name: str = "c360-usage",
    master: str = "local[*]",
    driver_memory: str = "6g",
    shuffle_partitions: int = 32,
    ui: bool = True,
):
    """A local SparkSession configured for this pipeline."""
    os.environ.setdefault("JAVA_HOME", find_java_home())
    from pyspark.sql import SparkSession

    spark = (
        SparkSession.builder.master(master)
        .appName(app_name)
        # Driver memory must be set before the JVM starts, which is why it's here and not in
        # spark-defaults. In local mode the driver also runs the tasks. 6 GB leaves room on a
        # 16 GB laptop for Docker (Postgres, the helpdesk API) and the OS.
        .config("spark.driver.memory", driver_memory)
        # Timestamps are instants; to_date() and string parsing use the session time zone.
        # Pinning UTC means results never depend on the laptop's zone. São Paulo days are
        # always computed explicitly (from_utc_timestamp), never implicitly.
        .config("spark.sql.session.timeZone", "UTC")
        # Write Parquet timestamps as the standard TIMESTAMP_MICROS logical type rather than
        # the legacy INT96 encoding, so Snowflake reads them as timestamps exactly.
        .config("spark.sql.parquet.outputTimestampType", "TIMESTAMP_MICROS")
        # Overwriting a partitioned folder replaces only the partitions being written, so
        # re-running one window never deletes the rest of the history.
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        # The default (200) is sized for clusters; a laptop has 10 cores. Adaptive query
        # execution (on by default) still merges small shuffle partitions.
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        .config("spark.ui.enabled", str(ui).lower())
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark
