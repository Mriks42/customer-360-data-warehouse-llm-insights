from datetime import date

import httpx

from ingestion import ddl, fx
from ingestion.http import RetryingGetter
from ingestion.windows import Window
from tests.ingestion.fakes import read_jsonl_gz


def getter_for(response: dict, seen: list):
    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request.url)
        return httpx.Response(200, json=response)

    return RetryingGetter(httpx.Client(transport=httpx.MockTransport(handler)))


def frankfurter(rates: dict[str, float]) -> dict:
    return {"amount": 1.0, "base": "BRL", "rates": {d: {"USD": r} for d, r in rates.items()}}


def test_request_uses_an_inclusive_end_date():
    seen = []
    fx.fetch_rates(getter_for(frankfurter({}), seen), Window(date(2017, 1, 1), date(2017, 2, 1)))
    assert seen[0].path.endswith("/2017-01-01..2017-01-31")
    assert seen[0].params["base"] == "BRL" and seen[0].params["symbols"] == "USD"


def test_weekend_window_drops_the_apis_fallback_to_friday(tmp_path):
    # Real behaviour: asking for Sat 2017-01-07..Sun 2017-01-08 returns Friday's rate.
    getter = getter_for(frankfurter({"2017-01-06": 0.31231}), [])
    saturday = Window(date(2017, 1, 7), date(2017, 1, 9))
    assert fx.fetch_rates(getter, saturday) == {}
    ex = fx.extract(getter, saturday, "lid", tmp_path)
    assert ex.rows == 0 and ex.uploads == []


def test_business_days_inside_the_window_are_kept(tmp_path):
    rates = {"2017-01-05": 0.31121, "2017-01-06": 0.31231, "2017-01-09": 0.31131}
    getter = getter_for(frankfurter(rates), [])
    ex = fx.extract(getter, Window(date(2017, 1, 5), date(2017, 1, 10)), "lid", tmp_path)
    lines = read_jsonl_gz(ex.uploads[0].local)
    assert ex.rows == 3 and [x["rate_date"] for x in lines] == list(rates)
    assert lines[0]["payload"] == {
        "date": "2017-01-05",
        "base": "BRL",
        "quote": "USD",
        "rate": 0.31121,
    }


def test_envelope_matches_the_raw_table():
    raw_cols = [
        c.lower() for c, _ in ddl.columns("FX_RATES") if c not in ("_LOAD_ID", "_LOADED_AT")
    ]
    assert list(fx.envelope(date(2017, 1, 5), 0.3)) == raw_cols
