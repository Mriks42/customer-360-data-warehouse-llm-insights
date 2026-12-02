"""The helpdesk client against the real FastAPI app, in-process (no server, no network)."""

from datetime import UTC, date, datetime, timedelta

import httpx
import pytest
from fastapi.testclient import TestClient

from ingestion import ddl, helpdesk
from ingestion.helpdesk import HelpdeskClient, HelpdeskError, envelope, to_naive_utc
from ingestion.windows import Window
from sources.helpdesk_api.app import TicketStore, create_app
from tests.ingestion.fakes import read_jsonl_gz

TOKEN = "test-token"
START = datetime(2017, 11, 20, tzinfo=UTC)


def ticket(ticket_id: int, updated: datetime) -> dict:
    ts = updated.isoformat().replace("+00:00", "Z")
    return {
        "ticket_id": ticket_id,
        "subject": "Where is my order?",
        "description": "Hi, my order is late.",
        "status": "closed",
        "priority": "normal",
        "channel": "email",
        "requester_name": "Ana Silva",
        "requester_email": "Ana.Silva@example.com ",
        "order_reference": None,
        "satisfaction_rating": None,
        "created_at": ts,
        "updated_at": ts,
        "solved_at": None,
        "comments": [],
    }


# 120 tickets across 5 days, every 61 minutes, plus one exactly on a midnight boundary.
TICKETS = [ticket(i, START + timedelta(minutes=61 * i)) for i in range(1, 121)]
TICKETS.append(ticket(999, datetime(2017, 11, 22, tzinfo=UTC)))


class FakeClock:
    def __init__(self):
        self.now = 1_000_000.0
        self.sleeps: list[float] = []

    def __call__(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.now += seconds


def api_client(rate_limit: int = 0, clock=None, token: str = TOKEN) -> TestClient:
    app = create_app(TicketStore(TICKETS), TOKEN, rate_limit, **({"clock": clock} if clock else {}))
    return TestClient(app, headers={"Authorization": f"Bearer {token}"})


def ids(tickets) -> list[int]:
    return [t["ticket_id"] for t in tickets]


def test_walks_every_page_and_returns_each_ticket_once():
    client = HelpdeskClient(api_client(), page_size=7)
    got = ids(client.iter_tickets(START, START + timedelta(days=10)))
    assert sorted(got) == sorted(ids(TICKETS))
    assert len(got) == len(set(got))


def test_day_windows_tile_with_no_gaps_or_overlaps():
    client = HelpdeskClient(api_client(), page_size=5)
    got = []
    for w in Window(date(2017, 11, 20), date(2017, 11, 26)).chunks("day"):
        got += ids(
            client.iter_tickets(helpdesk.utc_midnight(w.start), helpdesk.utc_midnight(w.end))
        )
    assert sorted(got) == sorted(ids(TICKETS))


def test_midnight_ticket_belongs_to_the_next_day_only():
    client = HelpdeskClient(api_client())
    day1 = ids(
        client.iter_tickets(datetime(2017, 11, 21, tzinfo=UTC), datetime(2017, 11, 22, tzinfo=UTC))
    )
    day2 = ids(
        client.iter_tickets(datetime(2017, 11, 22, tzinfo=UTC), datetime(2017, 11, 23, tzinfo=UTC))
    )
    assert 999 not in day1 and 999 in day2


def test_rate_limit_429_waits_for_retry_after():
    clock = FakeClock()
    client = HelpdeskClient(api_client(rate_limit=2, clock=clock), page_size=10, sleep=clock.sleep)
    got = ids(client.iter_tickets(START, START + timedelta(days=10)))
    assert len(got) == len(TICKETS)  # 13 pages through a 2-requests-per-minute limit
    assert clock.sleeps and all(s >= 1 for s in clock.sleeps)  # waited as the server asked


def _mock(responses: list):
    calls = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(request)
        item = responses.pop(0)
        if isinstance(item, Exception):
            raise item
        return item

    return httpx.Client(transport=httpx.MockTransport(handler), base_url="http://h"), calls


PAGE = {"tickets": [TICKETS[0]], "count": 1, "has_more": False, "next_cursor": None}


def test_server_errors_are_retried_with_growing_backoff():
    http, calls = _mock([httpx.Response(503), httpx.Response(502), httpx.Response(200, json=PAGE)])
    sleeps = []
    client = HelpdeskClient(http, sleep=sleeps.append, jitter=lambda: 0.5)
    assert ids(client.iter_tickets(START, START + timedelta(days=1))) == [1]
    assert len(calls) == 3 and sleeps == [1.0, 2.0]


def test_network_errors_give_up_after_max_attempts():
    http, calls = _mock([httpx.ConnectError("refused")] * 3)
    client = HelpdeskClient(http, max_attempts=3, sleep=lambda s: None)
    with pytest.raises(HelpdeskError, match="network error after 3 attempts"):
        list(client.iter_tickets(START, START + timedelta(days=1)))
    assert len(calls) == 3


def test_bad_token_fails_immediately_without_retrying():
    sleeps = []
    client = HelpdeskClient(api_client(token="wrong"), sleep=sleeps.append)
    with pytest.raises(HelpdeskError, match="HTTP 401"):
        list(client.iter_tickets(START, START + timedelta(days=1)))
    assert sleeps == []


def test_envelope_matches_the_raw_table_and_keeps_the_original_ticket():
    t = TICKETS[0]
    env = envelope(t)
    raw_cols = [
        c.lower() for c, _ in ddl.columns("HELPDESK_TICKETS") if c not in ("_LOAD_ID", "_LOADED_AT")
    ]
    assert list(env) == raw_cols
    assert env["payload"] is t  # untouched, including the noisy requester email
    assert env["_window_key"] == "2017-11-20 01:01:00"


def test_naive_utc_conversion():
    assert to_naive_utc("2017-05-10T23:30:00Z") == "2017-05-10 23:30:00"


def test_extract_writes_one_gzip_json_line_per_ticket(tmp_path):
    client = HelpdeskClient(api_client(), page_size=50)
    ex = helpdesk.extract(client, Window(date(2017, 11, 20), date(2017, 11, 22)), "lid", tmp_path)
    assert ex.file_format == "json" and ex.stage_root == "extracts/helpdesk/helpdesk_tickets/lid"
    lines = read_jsonl_gz(ex.uploads[0].local)
    assert (
        len(lines)
        == ex.rows
        == sum(1 for t in TICKETS if "2017-11-20" <= t["updated_at"][:10] < "2017-11-22")
    )
    assert lines[0]["payload"]["comments"] == []


def test_empty_window_produces_no_file(tmp_path):
    client = HelpdeskClient(api_client())
    ex = helpdesk.extract(client, Window(date(2016, 1, 1), date(2016, 1, 2)), "lid", tmp_path)
    assert ex.rows == 0 and ex.uploads == [] and not any(tmp_path.iterdir())
