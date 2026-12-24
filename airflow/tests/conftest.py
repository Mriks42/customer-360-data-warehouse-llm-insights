"""Fixtures for the DAG tests (run inside the Airflow image: make airflow-test)."""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

DAGS_DIR = Path(__file__).resolve().parents[1] / "dags"
# Airflow puts the DAGs folder on sys.path when it parses; do the same so the tests can
# import the DAG module's helpers (business_day, failure_callbacks) directly.
sys.path.insert(0, str(DAGS_DIR))


@pytest.fixture(scope="session")
def dagbag():
    from airflow.dag_processing.dagbag import DagBag

    return DagBag(dag_folder=str(DAGS_DIR))
