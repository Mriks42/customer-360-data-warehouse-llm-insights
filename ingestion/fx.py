"""Daily BRL -> USD exchange rates (ECB reference rates via the Frankfurter API).

Olist amounts are in Brazilian reais; dbt converts them to USD with these rates.

Two traps, both handled here:
- The ECB publishes on business days only, so weekends and holidays have no rate. Those
  gaps are filled in dbt (carry the last known rate forward), not invented here.
- For a range with no business day in it (e.g. a Saturday-only window), the API returns the
  *previous* business day's rate instead of nothing. That date is outside the window; if it
  were loaded, the window's DELETE wouldn't cover it and Friday's row would be duplicated.
  So only dates inside [start, end) are kept.
"""

from __future__ import annotations

from datetime import date, timedelta
from pathlib import Path

import httpx

from ingestion.config import FX_API_URL
from ingestion.files import write_ndjson_gz
from ingestion.http import RetryingGetter
from ingestion.snowflake_io import Extract, Upload, extract_stage_root
from ingestion.windows import Window

SOURCE = "fx"
RAW_TABLE = "FX_RATES"
BASE, QUOTE = "BRL", "USD"


def fetch_rates(getter: RetryingGetter, window: Window, base_url: str = FX_API_URL) -> dict:
    """{date: rate} for business days inside the window."""
    last_day = window.end - timedelta(days=1)  # the API's range end is inclusive
    data = getter.get_json(
        f"{base_url}/{window.start}..{last_day}", {"base": BASE, "symbols": QUOTE}
    )
    if data.get("base") != BASE:
        raise ValueError(f"unexpected FX response base: {data.get('base')}")
    out = {}
    for day, rates in data.get("rates", {}).items():
        d = date.fromisoformat(day)
        if window.start <= d < window.end:  # drop the API's fallback to an earlier day
            out[d] = rates[QUOTE]
    return out


def envelope(day: date, rate: float) -> dict:
    return {
        "rate_date": day.isoformat(),
        "payload": {"date": day.isoformat(), "base": BASE, "quote": QUOTE, "rate": rate},
        "_window_key": day.isoformat(),
    }


def extract(getter: RetryingGetter, window: Window, load_id: str, workdir: Path) -> Extract:
    rates = fetch_rates(getter, window)
    path = workdir / "fx-00000.jsonl.gz"
    rows = write_ndjson_gz((envelope(d, r) for d, r in sorted(rates.items())), path)
    uploads = [Upload(path, path.name)] if rows else []
    return Extract("json", extract_stage_root(SOURCE, RAW_TABLE, load_id), uploads, rows)


def default_getter() -> RetryingGetter:
    return RetryingGetter(httpx.Client(timeout=httpx.Timeout(30.0, connect=5.0)))
