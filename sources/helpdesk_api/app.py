"""Mock helpdesk API: serves generated support tickets like a SaaS helpdesk would.

Endpoints
  GET /health                         no auth; used by the Docker healthcheck
  GET /api/v2/tickets                 incremental list (updated_since / updated_before / cursor)
  GET /api/v2/tickets/{ticket_id}     one ticket

Contract decisions (the parts Phase 2 ingestion relies on):
- Half-open window: updated_since is inclusive (>=), updated_before exclusive (<). Daily
  windows [D, D+1) then cover time with no gaps and no overlaps, so re-running a day asks
  for exactly the same tickets (what makes Airflow backfills idempotent).
- Keyset cursor pagination ordered by (updated_at, ticket_id); see pagination.py.
- Bearer-token auth, and an optional per-minute rate limit returning 429 + Retry-After so
  the ingestion client must implement retry with backoff.

Storage is in memory: ~19k read-only tickets fit easily, and what matters here is the API
contract, not the database behind it.

Run locally:
  HELPDESK_API_TOKEN=dev uv run uvicorn \
      sources.helpdesk_api.app:create_app_from_env --factory
"""

from __future__ import annotations

import json
import math
import os
import secrets
import time
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path
from typing import Annotated, Literal

from fastapi import Depends, FastAPI, Header, HTTPException, Query
from pydantic import BaseModel

from sources.helpdesk_api.pagination import (
    InvalidCursorError,
    Key,
    Window,
    decode_cursor,
    encode_cursor,
    page_bounds,
)

DEFAULT_TICKETS_PATH = Path(__file__).resolve().parents[2] / "data/generated/helpdesk/tickets.jsonl"
MAX_LIMIT = 500


class Comment(BaseModel):
    comment_id: int
    author_type: Literal["customer", "agent"]
    author_name: str
    body: str
    created_at: str


class Ticket(BaseModel):
    ticket_id: int
    subject: str
    description: str
    status: Literal["new", "open", "pending", "solved", "closed"]
    priority: Literal["low", "normal", "high", "urgent"]
    channel: Literal["email", "web", "chat", "phone"]
    requester_name: str
    requester_email: str
    order_reference: str | None
    satisfaction_rating: Literal["good", "bad"] | None
    created_at: str
    updated_at: str
    solved_at: str | None
    comments: list[Comment]


class TicketPage(BaseModel):
    tickets: list[Ticket]
    count: int
    has_more: bool
    next_cursor: str | None


class TicketStore:
    """Tickets sorted by (updated_at, ticket_id), with a parallel list of sort keys."""

    def __init__(self, records: list[dict]):
        def key(t: dict) -> Key:
            return (datetime.fromisoformat(t["updated_at"].replace("Z", "+00:00")), t["ticket_id"])

        ordered = sorted(records, key=key)
        self.keys: list[Key] = [key(t) for t in ordered]
        self.tickets: list[dict] = ordered
        self.by_id: dict[int, dict] = {t["ticket_id"]: t for t in ordered}

    @classmethod
    def from_file(cls, path: Path) -> TicketStore:
        with open(path, encoding="utf-8") as fh:
            return cls([json.loads(line) for line in fh if line.strip()])

    def __len__(self) -> int:
        return len(self.tickets)


class RateLimiter:
    """Fixed one-minute windows. `clock` is injectable so tests don't sleep."""

    def __init__(self, per_minute: int, clock: Callable[[], float] = time.monotonic):
        self.per_minute, self.clock = per_minute, clock
        self.window_start, self.count = -1.0, 0

    def retry_after(self) -> int | None:
        """Count this request; return seconds to wait if it's over the limit, else None."""
        now = self.clock()
        window = math.floor(now / 60) * 60
        if window != self.window_start:
            self.window_start, self.count = window, 0
        if self.count >= self.per_minute:
            return max(1, math.ceil(window + 60 - now))
        self.count += 1
        return None


def _require_utc(name: str, value: datetime | None) -> datetime | None:
    if value is None:
        return None
    if value.tzinfo is None:
        raise HTTPException(422, f"{name} must include a time zone, e.g. 2017-11-24T00:00:00Z")
    return value.astimezone(UTC)


def create_app(
    store: TicketStore,
    api_token: str,
    rate_limit_per_min: int = 0,
    clock: Callable[[], float] = time.monotonic,
) -> FastAPI:
    app = FastAPI(
        title="Mock Helpdesk API",
        version="2.0",
        description="Generated support tickets for the Customer 360 project.",
    )
    limiter = RateLimiter(rate_limit_per_min, clock) if rate_limit_per_min > 0 else None
    expected_header = f"Bearer {api_token}".encode()

    def authenticate(authorization: Annotated[str | None, Header()] = None) -> None:
        # compare_digest: constant-time comparison, so response timing doesn't leak the token.
        if authorization is None or not secrets.compare_digest(
            authorization.encode(), expected_header
        ):
            raise HTTPException(
                401, "missing or invalid bearer token", headers={"WWW-Authenticate": "Bearer"}
            )

    def rate_limit() -> None:
        if limiter is not None and (wait := limiter.retry_after()) is not None:
            raise HTTPException(429, "rate limit exceeded", headers={"Retry-After": str(wait)})

    # Order matters: unauthenticated calls are rejected before they count toward the limit.
    protected = [Depends(authenticate), Depends(rate_limit)]

    @app.get("/health")
    def health() -> dict:
        return {"status": "ok", "tickets": len(store)}

    @app.get("/api/v2/tickets", response_model=TicketPage, dependencies=protected)
    def list_tickets(
        updated_since: Annotated[
            datetime | None, Query(description="Inclusive (>=), ISO 8601 with zone")
        ] = None,
        updated_before: Annotated[
            datetime | None, Query(description="Exclusive (<), ISO 8601 with zone")
        ] = None,
        limit: Annotated[int, Query(ge=1, le=MAX_LIMIT)] = 100,
        cursor: Annotated[
            str | None, Query(description="next_cursor from the previous page")
        ] = None,
    ) -> dict:
        window = Window(
            _require_utc("updated_since", updated_since),
            _require_utc("updated_before", updated_before),
        )
        if window.since and window.before and window.since > window.before:
            raise HTTPException(422, "updated_since must be <= updated_before")

        after: Key | None = None
        if cursor is not None:
            try:
                after, cursor_window = decode_cursor(cursor)
            except InvalidCursorError as exc:
                raise HTTPException(400, str(exc)) from exc
            filters_given = updated_since is not None or updated_before is not None
            if filters_given and window != cursor_window:
                raise HTTPException(
                    400, "cursor was issued for a different updated_since/updated_before"
                )
            window = cursor_window

        start, stop, has_more = page_bounds(store.keys, window, after, limit)
        tickets = store.tickets[start:stop]
        return {
            "tickets": tickets,
            "count": len(tickets),
            "has_more": has_more,
            "next_cursor": encode_cursor(store.keys[stop - 1], window) if has_more else None,
        }

    @app.get("/api/v2/tickets/{ticket_id}", response_model=Ticket, dependencies=protected)
    def get_ticket(ticket_id: int) -> dict:
        ticket = store.by_id.get(ticket_id)
        if ticket is None:
            raise HTTPException(404, f"ticket {ticket_id} not found")
        return ticket

    return app


def create_app_from_env() -> FastAPI:
    """Factory for uvicorn (`--factory`): reads configuration from environment variables."""
    path = Path(os.environ.get("HELPDESK_TICKETS_PATH", DEFAULT_TICKETS_PATH))
    rate = int(os.environ.get("HELPDESK_RATE_LIMIT_PER_MIN") or 0)
    return create_app(TicketStore.from_file(path), os.environ["HELPDESK_API_TOKEN"], rate)
