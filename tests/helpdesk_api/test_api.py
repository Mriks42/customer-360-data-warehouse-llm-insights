import json

import pytest
from fastapi.testclient import TestClient

from sources.helpdesk_api.app import TicketStore, create_app
from sources.helpdesk_api.pagination import Window, decode_cursor, encode_cursor

TOKEN = "test-token"
AUTH = {"Authorization": f"Bearer {TOKEN}"}

# updated_at values with deliberate ties: tickets 2, 3, 4 share one timestamp.
UPDATED = {
    1: "2017-11-23T10:00:00Z",
    2: "2017-11-24T00:00:00Z",
    3: "2017-11-24T00:00:00Z",
    4: "2017-11-24T00:00:00Z",
    5: "2017-11-24T13:30:00Z",
    6: "2017-11-24T23:59:59Z",
    7: "2017-11-25T00:00:00Z",  # exactly on the next day's boundary
    8: "2017-11-26T08:00:00Z",
}


def make_ticket(ticket_id: int, updated_at: str) -> dict:
    return {
        "ticket_id": ticket_id,
        "subject": "Where is my order?",
        "description": "Hi, my order is late.",
        "status": "closed",
        "priority": "normal",
        "channel": "email",
        "requester_name": "Ana Silva",
        "requester_email": "ana.silva@example.com",
        "order_reference": None,
        "satisfaction_rating": None,
        "created_at": "2017-11-20T10:00:00Z",
        "updated_at": updated_at,
        "solved_at": None,
        "comments": [
            {
                "comment_id": ticket_id,
                "author_type": "customer",
                "author_name": "Ana",
                "body": "Hi, my order is late.",
                "created_at": "2017-11-20T10:00:00Z",
            }
        ],
    }


# Shuffled on purpose: the store must sort by (updated_at, ticket_id) itself.
RECORDS = [make_ticket(i, UPDATED[i]) for i in (5, 3, 8, 1, 7, 2, 6, 4)]


@pytest.fixture
def client() -> TestClient:
    return TestClient(create_app(TicketStore(RECORDS), TOKEN))


def walk(client: TestClient, params: dict) -> list[int]:
    """Follow next_cursor until has_more is false; return ticket ids in order."""
    ids, cursor = [], None
    while True:
        query = dict(params, **({"cursor": cursor} if cursor else {}))
        body = client.get("/api/v2/tickets", params=query, headers=AUTH).json()
        ids += [t["ticket_id"] for t in body["tickets"]]
        assert body["count"] == len(body["tickets"])
        if not body["has_more"]:
            assert body["next_cursor"] is None
            return ids
        cursor = body["next_cursor"]


@pytest.mark.parametrize("limit", [1, 2, 3, 100])
def test_full_walk_returns_every_ticket_once_in_key_order(client, limit):
    assert walk(client, {"limit": limit}) == [1, 2, 3, 4, 5, 6, 7, 8]


def test_page_boundary_inside_a_tie_does_not_skip_or_repeat(client):
    # limit=2 splits the tie (2, 3, 4) across pages; ticket_id breaks the tie.
    first = client.get("/api/v2/tickets", params={"limit": 2}, headers=AUTH).json()
    assert [t["ticket_id"] for t in first["tickets"]] == [1, 2]
    assert walk(client, {"limit": 2}) == [1, 2, 3, 4, 5, 6, 7, 8]


def test_window_is_inclusive_start_exclusive_end(client):
    day = {"updated_since": "2017-11-24T00:00:00Z", "updated_before": "2017-11-25T00:00:00Z"}
    assert walk(client, {**day, "limit": 2}) == [2, 3, 4, 5, 6]  # 7 sits on the boundary


def test_consecutive_daily_windows_tile_exactly(client):
    days = ["2017-11-23", "2017-11-24", "2017-11-25", "2017-11-26", "2017-11-27"]
    ids = []
    for start, end in zip(days, days[1:], strict=False):
        ids += walk(
            client, {"updated_since": f"{start}T00:00:00Z", "updated_before": f"{end}T00:00:00Z"}
        )
    assert ids == [1, 2, 3, 4, 5, 6, 7, 8]  # no gaps, no duplicates


def test_offsets_other_than_utc_are_accepted(client):
    # 2017-11-23T22:00-02:00 == 2017-11-24T00:00Z
    params = {
        "updated_since": "2017-11-23T22:00:00-02:00",
        "updated_before": "2017-11-24T00:00:01Z",
    }
    assert walk(client, params) == [2, 3, 4]


def test_cursor_alone_continues_with_the_original_window(client):
    params = {"updated_since": "2017-11-24T00:00:00Z", "limit": 2}
    first = client.get("/api/v2/tickets", params=params, headers=AUTH).json()
    # The cursor carries the window; page size stays a per-request choice.
    second = client.get(
        "/api/v2/tickets", params={"cursor": first["next_cursor"], "limit": 2}, headers=AUTH
    )
    assert [t["ticket_id"] for t in second.json()["tickets"]] == [4, 5]


def test_cursor_with_different_filters_is_rejected(client):
    first = client.get("/api/v2/tickets", params={"limit": 2}, headers=AUTH).json()
    resp = client.get(
        "/api/v2/tickets",
        params={"cursor": first["next_cursor"], "updated_since": "2017-11-25T00:00:00Z"},
        headers=AUTH,
    )
    assert resp.status_code == 400


@pytest.mark.parametrize("cursor", ["not-a-cursor", "e30", "eyJrIjpbMV19"])
def test_malformed_cursor_is_400(client, cursor):
    resp = client.get("/api/v2/tickets", params={"cursor": cursor}, headers=AUTH)
    assert resp.status_code == 400


@pytest.mark.parametrize(
    "params",
    [
        {"limit": 0},
        {"limit": 501},
        {"updated_since": "2017-11-24T00:00:00"},  # no time zone
        {"updated_since": "not-a-date"},
        {"updated_since": "2017-11-25T00:00:00Z", "updated_before": "2017-11-24T00:00:00Z"},
    ],
)
def test_invalid_parameters_are_422(client, params):
    assert client.get("/api/v2/tickets", params=params, headers=AUTH).status_code == 422


@pytest.mark.parametrize(
    "headers", [{}, {"Authorization": "Bearer wrong"}, {"Authorization": TOKEN}]
)
def test_auth_required(client, headers):
    resp = client.get("/api/v2/tickets", headers=headers)
    assert resp.status_code == 401
    assert resp.headers["WWW-Authenticate"] == "Bearer"


def test_health_needs_no_auth(client):
    assert client.get("/health").json() == {"status": "ok", "tickets": 8}


def test_get_single_ticket_and_404(client):
    assert client.get("/api/v2/tickets/3", headers=AUTH).json()["ticket_id"] == 3
    assert client.get("/api/v2/tickets/999", headers=AUTH).status_code == 404


def test_rate_limit_returns_429_with_retry_after():
    now = [120.0]
    client = TestClient(
        create_app(TicketStore(RECORDS), TOKEN, rate_limit_per_min=2, clock=lambda: now[0])
    )
    assert client.get("/api/v2/tickets", headers=AUTH).status_code == 200
    assert client.get("/api/v2/tickets", headers=AUTH).status_code == 200
    now[0] = 135.0
    limited = client.get("/api/v2/tickets", headers=AUTH)
    assert limited.status_code == 429
    assert limited.headers["Retry-After"] == "45"
    assert client.get("/api/v2/tickets").status_code == 401  # unauthenticated: not counted
    now[0] = 180.0  # next minute
    assert client.get("/api/v2/tickets", headers=AUTH).status_code == 200


def test_cursor_round_trip():
    from datetime import UTC, datetime

    key = (datetime(2017, 11, 24, tzinfo=UTC), 3)
    window = Window(datetime(2017, 11, 24, tzinfo=UTC), None)
    assert decode_cursor(encode_cursor(key, window)) == (key, window)


def test_store_loads_generated_jsonl(tmp_path):
    path = tmp_path / "tickets.jsonl"
    path.write_text("".join(json.dumps(t) + "\n" for t in RECORDS))
    assert [k[1] for k in TicketStore.from_file(path).keys] == [1, 2, 3, 4, 5, 6, 7, 8]
