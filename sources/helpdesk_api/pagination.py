"""Keyset (cursor) pagination over tickets sorted by (updated_at, ticket_id).

Why keyset instead of `?page=N` (offset): with offsets, a record that changes between two
page requests moves to a different position, so the client skips or repeats rows. A keyset
cursor says "rows strictly after this exact (updated_at, ticket_id)", which stays correct
however the data shifts. ticket_id breaks ties, because many tickets share an updated_at.

The cursor is opaque base64 holding the last key AND the time window it was issued for, so
a client can't accidentally continue a cursor with different filters.
"""

from __future__ import annotations

import base64
import binascii
import json
from bisect import bisect_left, bisect_right
from dataclasses import dataclass
from datetime import datetime

Key = tuple[datetime, int]  # (updated_at, ticket_id)


class InvalidCursorError(ValueError):
    pass


@dataclass(frozen=True)
class Window:
    """Half-open time window [since, before) on updated_at. None = unbounded."""

    since: datetime | None = None
    before: datetime | None = None


def _iso(ts: datetime | None) -> str | None:
    return ts.isoformat() if ts else None


def _parse(value: str | None) -> datetime | None:
    if value is None:
        return None
    ts = datetime.fromisoformat(value)
    if ts.tzinfo is None:
        raise ValueError("naive timestamp in cursor")
    return ts


def encode_cursor(last: Key, window: Window) -> str:
    payload = {
        "k": [last[0].isoformat(), last[1]],
        "s": _iso(window.since),
        "b": _iso(window.before),
    }
    raw = json.dumps(payload, separators=(",", ":")).encode()
    return base64.urlsafe_b64encode(raw).decode().rstrip("=")


def decode_cursor(cursor: str) -> tuple[Key, Window]:
    try:
        raw = base64.urlsafe_b64decode(cursor + "=" * (-len(cursor) % 4))
        payload = json.loads(raw)
        ts, ticket_id = payload["k"]
        last = (_parse(ts), int(ticket_id))
        window = Window(_parse(payload["s"]), _parse(payload["b"]))
    except (
        binascii.Error,
        UnicodeDecodeError,
        json.JSONDecodeError,
        KeyError,
        TypeError,
        ValueError,
    ) as exc:
        raise InvalidCursorError("malformed cursor") from exc
    if last[0] is None:
        raise InvalidCursorError("malformed cursor")
    return last, window  # type: ignore[return-value]


def page_bounds(
    keys: list[Key], window: Window, after: Key | None, limit: int
) -> tuple[int, int, bool]:
    """Return (start, stop, has_more) as slice indices into the sorted `keys`.

    Binary search keeps every page O(log n), however deep the client has paged.
    ticket_ids are >= 1, so (ts, -1) sorts before every real key at that timestamp.
    """
    lo = 0 if window.since is None else bisect_left(keys, (window.since, -1))
    hi = len(keys) if window.before is None else bisect_left(keys, (window.before, -1))
    if after is not None:
        lo = max(lo, bisect_right(keys, after))
    stop = min(lo + limit, hi)
    return lo, max(stop, lo), stop < hi
