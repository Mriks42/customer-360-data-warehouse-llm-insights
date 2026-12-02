"""Cross-source validation: do identity keys line up across every Phase 1 source?

Reads Postgres, the generated files, and the running helpdesk API, then prints a
PASS/FAIL report (exit code 1 if anything fails).

Independence: the rules are re-implemented here rather than imported from the generators
(hashes via hashlib, the CRM top-1,000 as SQL, time zones via zoneinfo), so a bug in a
generator can't make its own check pass.

Run:  uv run --env-file .env python -m scripts.validate_sources
"""

from __future__ import annotations

import csv
import gzip
import hashlib
import json
import os
import sys
import urllib.error
import urllib.parse
import urllib.request
from collections import Counter, defaultdict
from concurrent.futures import ProcessPoolExecutor
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

from generators.common import OLIST_FILES
from generators.config import Paths, default_paths
from sources.postgres.load_olist import connect

SAO_PAULO = ZoneInfo("America/Sao_Paulo")
NOISE_TOLERANCE = 0.01  # observed noise rates must be within 1 percentage point of config


def sha256_email(email: str) -> str:
    return hashlib.sha256(email.strip().lower().encode()).hexdigest()


def parse_utc(value: str) -> datetime:
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def read_csv(path: Path) -> list[dict[str, str]]:
    with open(path, newline="", encoding="utf-8-sig") as fh:
        return list(csv.DictReader(fh))


def read_daily(paths: Paths, table: str) -> list[dict[str, str]]:
    rows: list[dict[str, str]] = []
    for path in sorted((paths.marketing / table).glob("dt=*/*.csv")):
        rows += read_csv(path)
    return rows


@dataclass
class Report:
    rows: list[tuple[bool, str, str]] = field(default_factory=list)

    def check(self, name: str, ok: bool, detail: str) -> None:
        self.rows.append((ok, name, detail))
        print(f"  {'PASS' if ok else 'FAIL'}  {name:<44} {detail}", flush=True)

    @property
    def ok(self) -> bool:
        return all(ok for ok, _, _ in self.rows)


# --------------------------------------------------------------------------------------
# Usage-log scan (parallel over files)
# --------------------------------------------------------------------------------------


def scan_usage_file(path: Path) -> dict:
    """Only identity-bearing lines are parsed: login, purchase, and utm landings."""
    logins, purchases, campaigns, events = [], [], Counter(), 0
    with gzip.open(path, "rb") as fh:
        for line in fh:
            events += 1
            if b'"login"' in line:
                e = json.loads(line)
                logins.append((e["user_hash"], e["device_id"], e["event_ts"]))
            elif b'"purchase"' in line:
                e = json.loads(line)
                purchases.append((e["order_id"], e["device_id"], e["event_ts"]))
            if b'"utm_campaign"' in line:
                campaigns[json.loads(line)["utm_campaign"]] += 1
            if b'"session_id"' in line:
                campaigns["__session_id_found__"] += 1
    return {"logins": logins, "purchases": purchases, "campaigns": campaigns, "events": events}


def scan_usage(paths: Paths) -> dict:
    files = sorted(paths.usage_logs.glob("dt=*/*.jsonl.gz"))
    total = {
        "logins": [],
        "purchases": [],
        "campaigns": Counter(),
        "events": 0,
        "files": len(files),
    }
    with ProcessPoolExecutor() as pool:
        for part in pool.map(scan_usage_file, files, chunksize=16):
            total["logins"] += part["logins"]
            total["purchases"] += part["purchases"]
            total["campaigns"].update(part["campaigns"])
            total["events"] += part["events"]
    return total


# --------------------------------------------------------------------------------------
# Checks
# --------------------------------------------------------------------------------------


def check_postgres(report: Report, conn, paths: Paths) -> dict:
    print("Postgres")
    expected = {
        "product_category_name_translation": "category_translation",
        "products": "products",
        "sellers": "sellers",
        "customers": "customers",
        "orders": "orders",
        "order_items": "order_items",
        "order_payments": "order_payments",
        "order_reviews": "order_reviews",
        "geolocation": "geolocation",
    }
    mismatches = []
    for table, key in expected.items():
        csv_rows = len(read_csv(paths.olist / OLIST_FILES[key]))
        pg_rows = conn.execute(f"SELECT count(*) FROM olist.{table}").fetchone()[0]
        if csv_rows != pg_rows:
            mismatches.append(f"{table}: csv={csv_rows} pg={pg_rows}")
    report.check(
        "row counts equal the Olist CSVs",
        not mismatches,
        "; ".join(mismatches) or f"{len(expected)} tables match",
    )

    accounts = dict(conn.execute("SELECT customer_unique_id, email FROM olist.customer_accounts"))
    spine = {
        r["customer_unique_id"]: r["email"] for r in read_csv(paths.identity / "customers.csv")
    }
    people = conn.execute(
        "SELECT count(DISTINCT customer_unique_id), count(*) FROM olist.customers"
    ).fetchone()
    report.check(
        "one account per real person",
        len(accounts) == people[0],
        f"{len(accounts):,} accounts behind {people[1]:,} per-order customer_ids",
    )
    canonical = all(e == e.strip().lower() for e in accounts.values())
    unique = len(set(accounts.values())) == len(accounts)
    report.check(
        "account emails unique and canonical",
        canonical and unique,
        f"unique={unique}, canonical={canonical}",
    )
    report.check(
        "accounts equal the identity spine", accounts == spine, f"{len(spine):,} spine rows"
    )

    orders = {
        oid: (uid, ts.replace(tzinfo=SAO_PAULO).astimezone(UTC))
        for oid, uid, ts in conn.execute(
            "SELECT o.order_id, c.customer_unique_id, o.order_purchase_timestamp "
            "FROM olist.orders o JOIN olist.customers c USING (customer_id)"
        )
    }
    return {"accounts": accounts, "orders": orders}


def check_crm(report: Report, conn, paths: Paths) -> None:
    print("Salesforce contacts file")
    rows = read_csv(paths.crm / "salesforce_contacts.csv")
    top = [
        email
        for (email,) in conn.execute("""
        SELECT a.email
        FROM olist.customer_accounts a
        JOIN olist.customers c USING (customer_unique_id)
        JOIN olist.orders o USING (customer_id)
        JOIN olist.order_payments p USING (order_id)
        WHERE o.order_status NOT IN ('canceled', 'unavailable')
        GROUP BY a.customer_unique_id, a.email
        HAVING sum(p.payment_value) > 0
        ORDER BY sum(p.payment_value) DESC, a.customer_unique_id
        LIMIT 1000""")
    ]
    report.check(
        "contacts = top 1,000 by spend (SQL recompute)",
        [r["Email"] for r in rows] == top,
        f"{len(rows):,} contacts",
    )
    tiers = Counter(r["Tier__c"] for r in rows)
    report.check(
        "tier sizes", tiers == {"Platinum": 100, "Gold": 300, "Silver": 600}, str(dict(tiers))
    )


def check_helpdesk(report: Report, paths: Paths, pg: dict, cfg: dict) -> None:
    print("Helpdesk tickets")
    with open(paths.helpdesk / "tickets.jsonl", encoding="utf-8") as fh:
        tickets = [json.loads(line) for line in fh]
    by_email = {e: uid for uid, e in pg["accounts"].items()}
    unresolved = [
        t["ticket_id"] for t in tickets if t["requester_email"].strip().lower() not in by_email
    ]
    report.check(
        "requester emails resolve after trim+lower",
        not unresolved,
        f"{len(tickets) - len(unresolved):,}/{len(tickets):,} resolve",
    )
    noisy = sum(
        t["requester_email"] != t["requester_email"].strip().lower() for t in tickets
    ) / len(tickets)
    expected = cfg["ticket_email_noise_rate"]
    report.check(
        "requester email noise rate",
        abs(noisy - expected) <= NOISE_TOLERANCE,
        f"observed {noisy:.2%}, configured {expected:.0%}",
    )
    referenced = [t for t in tickets if t["order_reference"]]
    wrong = [
        t["ticket_id"]
        for t in referenced
        if pg["orders"][t["order_reference"]][0] != by_email[t["requester_email"].strip().lower()]
    ]
    report.check(
        "order_reference belongs to the requester",
        not wrong,
        f"{len(referenced):,} tickets carry an order reference",
    )
    ids = [t["ticket_id"] for t in tickets]
    report.check(
        "ticket ids unique and sequential", ids == list(range(1, len(ids) + 1)), f"1..{len(ids):,}"
    )

    base = os.environ.get("HELPDESK_API_URL", "http://localhost:8000").rstrip("/")
    token = os.environ.get("HELPDESK_API_TOKEN", "")
    seen, cursor, pages = [], None, 0
    try:
        while True:
            query = {"limit": 500, **({"cursor": cursor} if cursor else {})}
            req = urllib.request.Request(
                f"{base}/api/v2/tickets?{urllib.parse.urlencode(query)}",
                headers={"Authorization": f"Bearer {token}"},
            )
            with urllib.request.urlopen(req, timeout=30) as resp:
                body = json.load(resp)
            pages += 1
            seen += [t["ticket_id"] for t in body["tickets"]]
            if not body["has_more"]:
                break
            cursor = body["next_cursor"]
        ok = sorted(seen) == ids and len(seen) == len(set(seen))
        report.check(
            "API walk returns every ticket exactly once",
            ok,
            f"{len(seen):,} tickets in {pages} pages",
        )
    except (urllib.error.URLError, OSError) as exc:
        report.check(
            "API walk returns every ticket exactly once",
            False,
            f"API not reachable at {base} ({exc}); run `make api`",
        )


def check_marketing(report: Report, paths: Paths, pg: dict, cfg: dict) -> dict[str, str]:
    print("Marketing exports")
    customer_hash = {sha256_email(e): uid for uid, e in pg["accounts"].items()}
    prospects = read_csv(paths.identity / "prospects.csv")
    prospect_hash = {sha256_email(p["email"]) for p in prospects}
    expected_prospects = round(cfg["prospect_ratio"] * len(pg["accounts"]))
    report.check(
        "prospect count",
        len(prospects) == expected_prospects,
        f"{len(prospects):,} prospects (expected {expected_prospects:,})",
    )

    events = read_daily(paths, "email_events")
    unknown = {e["user_hash"] for e in events} - customer_hash.keys() - prospect_hash
    kinds = Counter(e["event_type"] for e in events)
    report.check(
        "every email-event hash is a customer or prospect",
        not unknown,
        ", ".join(f"{k}={v:,}" for k, v in sorted(kinds.items())),
    )
    raw_emails = sum("@" in v for e in events for v in e.values())
    report.check("no raw emails in marketing exports", raw_emails == 0, f"{raw_emails} found")

    clicks = defaultdict(list)
    for e in events:
        if e["event_type"] == "click":
            clicks[e["user_hash"]].append((parse_utc(e["event_ts"]), e["campaign_id"]))
    attributions = read_daily(paths, "email_attributions")
    bad = []
    for a in attributions:
        uid, purchase = pg["orders"][a["order_id"]]
        if customer_hash.get(a["user_hash"]) != uid or parse_utc(a["attributed_at"]) != purchase:
            bad.append(a["order_id"])
            continue
        window = [
            c for c in clicks[a["user_hash"]] if purchase - timedelta(days=7) <= c[0] < purchase
        ]
        if not window or max(window) != (parse_utc(a["click_ts"]), a["campaign_id"]):
            bad.append(a["order_id"])
    report.check(
        "attributions: right customer, last click within 7 days",
        not bad,
        f"{len(attributions):,} attributed orders",
    )
    return {c["campaign_id"]: c["channel"] for c in read_daily(paths, "campaigns")}


def check_usage(
    report: Report, paths: Paths, pg: dict, campaigns: dict[str, str], cfg: dict
) -> None:
    print("Usage logs (scanning all files)")
    scan = scan_usage(paths)
    report.check(
        "usage events present",
        scan["events"] > 0,
        f"{scan['events']:,} events in {scan['files']:,} files",
    )
    report.check(
        "no session_id in raw events",
        "__session_id_found__" not in scan["campaigns"],
        "sessions must be inferred in Phase 3",
    )

    customer_hash = {sha256_email(e): uid for uid, e in pg["accounts"].items()}
    owner = {r["device_id"]: r["owner_id"] for r in read_csv(paths.identity / "devices.csv")}
    first_purchase: dict[str, datetime] = {}
    for uid, ts in pg["orders"].values():
        first_purchase[uid] = min(ts, first_purchase.get(uid, ts))
    bad_logins = [
        (h, d)
        for h, d, ts in scan["logins"]
        if customer_hash.get(h) is None
        or owner.get(d) != customer_hash[h]
        or parse_utc(ts) < first_purchase[customer_hash[h]] - timedelta(hours=2)
    ]
    report.check(
        "logins: customer hash, own device, account exists",
        not bad_logins,
        f"{len(scan['logins']):,} logins, {len(bad_logins)} bad",
    )

    counts = Counter(o for o, _, _ in scan["purchases"])
    bad_purchases = [
        o
        for o, d, ts in scan["purchases"]
        if o not in pg["orders"]
        or owner.get(d) != pg["orders"][o][0]
        or parse_utc(ts) != pg["orders"][o][1]
    ]
    duplicates = [o for o, n in counts.items() if n > 1]
    full_scale = cfg["usage_customer_sample_pct"] >= 100
    missing = len(pg["orders"]) - len(counts) if full_scale else 0
    report.check(
        "purchase events: real order, own device, exact UTC time",
        not bad_purchases and not duplicates and missing == 0,
        f"{len(counts):,} orders with a purchase event" + ("" if full_scale else " (sampled run)"),
    )
    unknown = set(scan["campaigns"]) - set(campaigns)
    report.check(
        "utm campaigns exist in the campaigns export",
        not unknown,
        f"{sum(scan['campaigns'].values()):,} tagged landings",
    )


def main() -> int:
    paths = default_paths()
    manifest = json.loads(paths.manifest.read_text())
    cfg = manifest["config"]
    print(
        f"Validating sources (seed {manifest['seed']}, "
        f"{cfg['usage_customer_sample_pct']:g}% customer sample)\n"
    )
    report = Report()
    with connect() as conn:
        pg = check_postgres(report, conn, paths)
        check_crm(report, conn, paths)
    check_helpdesk(report, paths, pg, cfg)
    campaigns = check_marketing(report, paths, pg, cfg)
    check_usage(report, paths, pg, campaigns, cfg)
    failed = sum(not ok for ok, _, _ in report.rows)
    print(f"\n{len(report.rows) - failed}/{len(report.rows)} checks passed")
    return 0 if report.ok else 1


if __name__ == "__main__":
    sys.exit(main())
