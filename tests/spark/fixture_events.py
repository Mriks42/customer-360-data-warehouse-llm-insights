"""Hand-made usage events: each sessionization edge case appears once, on its own device.

All timestamps are UTC, as in the real logs. The cases sit in May 2017, when São Paulo was
on UTC-3 (no daylight saving), so local time = UTC - 3 h, local midnight = 03:00 UTC and
UTC midnight = 21:00 local. The comment on each event gives its local time.

Files are written like the generator writes them: gzip JSON lines in dt=<UTC day>/ folders,
one folder for every day of the fixture history, even when a day has no events.

Expected sessions (15) and daily rows (5) are spelled out in the tests.
"""

from __future__ import annotations

import gzip
import hashlib
import json
from collections import defaultdict
from datetime import date, timedelta
from pathlib import Path

from generators.common import email_sha256
from spark.read_plan import History

HISTORY = History(date(2017, 5, 6), date(2017, 5, 13))  # UTC days; São Paulo 05-05..05-12

H_ALICE = email_sha256("alice@example.com")
H_BOB = email_sha256("bob@example.com")
H_CAROL = email_sha256("carol@example.com")
H_DAVE = email_sha256("dave@example.com")
H_ERIN = email_sha256("erin@example.com")

PLATFORMS = {
    "dev-gaps": "web",
    "dev-sp-midnight": "android",
    "dev-utc-midnight": "ios",
    "dev-alice-phone": "android",
    "dev-alice-laptop": "web",
    "dev-anon": "web",
    "dev-shared": "web",
    "dev-two-users": "web",
    "dev-dupes": "ios",
    "dev-dst": "android",
    "dev-bot": "web",
}

URLS = {
    "page_view": "/",
    "search": "/search",
    "add_to_cart": "/cart",
    "remove_from_cart": "/cart",
    "begin_checkout": "/checkout",
    "login": "/login",
    "purchase": "/checkout/confirmation",
}


def ev(device: str, ts: str, event_type: str, event_id: str | None = None, **extra) -> dict:
    """One event. `ts` is UTC without the date's 'T'/'Z' noise: '2017-05-10 13:00:00.000'."""
    iso = ts.replace(" ", "T") + "Z"
    eid = event_id or hashlib.md5(f"{device}|{iso}|{event_type}".encode()).hexdigest()
    page = f"/p/{extra['product_id']}" if event_type == "product_view" else URLS[event_type]
    return {
        "event_id": eid,
        "event_ts": iso,
        "device_id": device,
        "platform": PLATFORMS[device],
        "event_type": event_type,
        "page_url": page,
        **extra,
    }


EMAIL_UTM = {"utm_source": "newsletter", "utm_medium": "email", "utm_campaign": "cmp-email-1"}
SEARCH_UTM = {"utm_source": "google", "utm_medium": "cpc", "utm_campaign": "paid_search-1"}
SOCIAL_UTM = {"utm_source": "facebook", "utm_medium": "paid_social", "utm_campaign": "social-1"}

EVENTS: list[dict] = [
    # --- Gaps: a gap of exactly 30:00 continues; 30:00.001 splits. 25 and 35 minutes are
    # from the generator's 20-40 minute band. -> 3 sessions: 2, 2 and 1 events.
    ev("dev-gaps", "2017-05-10 13:00:00.000", "page_view"),  # 10:00 local
    ev("dev-gaps", "2017-05-10 13:30:00.000", "product_view", product_id="P1"),  # +30:00
    ev("dev-gaps", "2017-05-10 14:00:00.001", "page_view"),  # +30:00.001 -> new session
    ev("dev-gaps", "2017-05-10 14:25:00.001", "search", search_query="garden"),  # +25 min
    ev("dev-gaps", "2017-05-10 15:00:00.001", "page_view"),  # +35 min -> new session
    # --- Crosses São Paulo midnight: one session, counted on its start day (05-10).
    ev("dev-sp-midnight", "2017-05-11 02:50:00.000", "page_view"),  # 23:50 local, 05-10
    ev("dev-sp-midnight", "2017-05-11 03:10:00.000", "product_view", product_id="P2"),  # 00:10
    ev("dev-sp-midnight", "2017-05-11 03:25:00.000", "product_view", product_id="P3"),  # 00:25
    # --- Crosses UTC midnight: the events are in two files, still one session.
    ev("dev-utc-midnight", "2017-05-10 23:50:00.000", "page_view"),  # 20:50 local
    ev("dev-utc-midnight", "2017-05-11 00:05:00.000", "search", search_query="toys"),  # 21:05
    # --- Alice's phone. Day 1: anonymous, arrives from an email (stitched backward later).
    ev("dev-alice-phone", "2017-05-06 15:00:00.000", "page_view", **EMAIL_UTM),  # 12:00 local
    ev("dev-alice-phone", "2017-05-06 15:03:00.000", "product_view", product_id="P1"),
    # Day 5: logs in mid-session and buys. The two events before the login are hers too.
    ev("dev-alice-phone", "2017-05-10 15:00:00.000", "page_view"),
    ev("dev-alice-phone", "2017-05-10 15:02:00.000", "product_view", product_id="P1"),
    ev("dev-alice-phone", "2017-05-10 15:05:00.000", "login", user_hash=H_ALICE),
    ev("dev-alice-phone", "2017-05-10 15:07:00.000", "add_to_cart", product_id="P1"),
    ev("dev-alice-phone", "2017-05-10 15:10:00.000", "begin_checkout"),
    ev("dev-alice-phone", "2017-05-10 15:12:00.000", "purchase", order_id="O1"),
    # Day 7: anonymous again, no new login (stitched forward).
    ev("dev-alice-phone", "2017-05-12 15:00:00.000", "page_view"),
    ev("dev-alice-phone", "2017-05-12 15:04:00.000", "product_view", product_id="P4"),
    # --- Alice's laptop, at the same time as her phone: a second session (per device).
    # Adds to cart but doesn't buy: an abandoned cart.
    ev("dev-alice-laptop", "2017-05-10 15:01:00.000", "page_view"),
    ev("dev-alice-laptop", "2017-05-10 15:03:00.000", "login", user_hash=H_ALICE),
    ev("dev-alice-laptop", "2017-05-10 15:06:00.000", "add_to_cart", product_id="P2"),
    # --- A device that never logs in: in the sessions table, not in the daily table.
    ev("dev-anon", "2017-05-10 18:00:00.000", "page_view", **SEARCH_UTM),
    ev("dev-anon", "2017-05-10 18:01:00.000", "product_view", product_id="P1"),
    # --- A shared computer: Bob, then Carol, then someone anonymous. Only sessions with
    # their own login are attributed; the anonymous one could be either, so nobody's.
    ev("dev-shared", "2017-05-10 16:00:00.000", "page_view", **SOCIAL_UTM),  # 13:00 local
    ev("dev-shared", "2017-05-10 16:01:00.000", "login", user_hash=H_BOB),
    ev("dev-shared", "2017-05-10 19:00:00.000", "page_view"),
    ev("dev-shared", "2017-05-10 19:02:00.000", "login", user_hash=H_CAROL),
    ev("dev-shared", "2017-05-10 21:00:00.000", "page_view"),
    # --- Two people log in within one session: unattributed.
    ev("dev-two-users", "2017-05-10 17:00:00.000", "page_view"),
    ev("dev-two-users", "2017-05-10 17:05:00.000", "login", user_hash=H_DAVE),
    ev("dev-two-users", "2017-05-10 17:10:00.000", "login", user_hash=H_ERIN),
    # --- Out of order in the file, and one event delivered twice: 1 session, 3 events.
    ev("dev-dupes", "2017-05-10 10:10:00.000", "page_view", event_id="dupe-b"),
    ev("dev-dupes", "2017-05-10 10:00:00.000", "page_view", event_id="dupe-a"),
    ev("dev-dupes", "2017-05-10 10:10:00.000", "page_view", event_id="dupe-b"),
    ev("dev-dupes", "2017-05-10 10:05:00.000", "search", event_id="dupe-c", search_query="x"),
]

# Brazil's clocks jumped from 00:00 to 01:00 on 2017-10-15. Real time between these events
# is 15 minutes; the local wall clock moves 1 h 15 min. One session, on 2017-10-14.
DST_HISTORY = History(date(2017, 10, 14), date(2017, 10, 17))
DST_EVENTS = [
    ev("dev-dst", "2017-10-15 02:50:00.000", "page_view"),  # 23:50 on 10-14 (UTC-3)
    ev("dev-dst", "2017-10-15 03:05:00.000", "search", search_query="tv"),  # 01:05 on 10-15 (UTC-2)
]


def bot_events() -> list[dict]:
    """A device active every 20 minutes for 29 hours, from 17:00 local on 05-10: a session
    that is still going at the end of the data a 05-10 window reads."""
    start = date(2017, 5, 10)
    out = []
    for i in range(0, 29 * 3):
        minutes = 20 * 60 + 20 * i  # from 20:00 UTC
        day = start + timedelta(days=minutes // 1440)
        hh, mm = divmod(minutes % 1440, 60)
        out.append(ev("dev-bot", f"{day} {hh:02d}:{mm:02d}:00.000", "page_view"))
    return out


def write_events(root: Path, events: list[dict], history: History) -> Path:
    """Write events into dt=<UTC day>/part-fixture.jsonl.gz, keeping their list order, with a
    folder for every day of `history` (empty when the day has no events)."""
    by_day: dict[str, list[dict]] = defaultdict(list)
    for e in events:
        by_day[e["event_ts"][:10]].append(e)
    day = history.utc_start
    while day < history.utc_end:
        (root / f"dt={day}").mkdir(parents=True, exist_ok=True)
        day += timedelta(days=1)
    for day_str, rows in by_day.items():
        folder = root / f"dt={day_str}"
        folder.mkdir(parents=True, exist_ok=True)
        with gzip.open(folder / "part-fixture.jsonl.gz", "wt", encoding="utf-8") as fh:
            for row in rows:
                fh.write(json.dumps(row, separators=(",", ":")) + "\n")
    return root
