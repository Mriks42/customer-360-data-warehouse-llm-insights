"""Shared pytest fixtures.

Unit tests run every generator against tests/fixtures/olist: seven hand-made orders where
each edge case appears exactly once (late delivery, low review, both, neither, a cancelled
order, an order with no items, a repeat buyer, a review_id shared by two orders, a purchase
that crosses midnight in UTC, one during Brazilian daylight saving time).
"""

from __future__ import annotations

from pathlib import Path

import pytest

from generators.common import OlistData, load_olist
from generators.config import Config, Paths

FIXTURE_OLIST = Path(__file__).parent / "fixtures" / "olist"


def fid(name: str) -> str:
    """Fixture ids are readable names padded to Olist's 32-character id length."""
    return name.ljust(32, "0")


@pytest.fixture
def paths(tmp_path: Path) -> Paths:
    return Paths(olist=FIXTURE_OLIST, data=tmp_path / "data")


@pytest.fixture
def cfg() -> Config:
    return Config()


@pytest.fixture(scope="session")
def olist() -> OlistData:
    return load_olist(FIXTURE_OLIST)
