"""Marketing exports, written like daily files from an email platform and ad platforms.

Writes daily CSVs to data/landing/marketing/<table>/dt=YYYY-MM-DD/<table>_YYYY-MM-DD.csv:
  campaigns            one row per campaign, in the file for the day it was created
  email_events         send / open / click / unsubscribe, keyed by sha256(email) only
  email_attributions   orders the email platform credits to a click (last click, 7 days)
  ad_spend             impressions, clicks, spend_brl per day x paid channel x campaign

Every day in the simulated window gets a file for every table, even when it has no rows,
so ingestion can tell "no data that day" from "file missing".

Rules (parameters in Config):
- Email: one campaign every Tuesday 10:00 (São Paulo), plus Black Friday specials. Each
  goes to a random 10-20% of people who are subscribed (opted in, not unsubscribed).
- Opens ~20% (varies per campaign), clicks ~12% of opens, unsubscribes ~0.2% of sends.
  Opens and clicks lag sends, so they land in later daily files.
- Tied to real orders: for ~15% of orders whose customer was already subscribed, the
  customer clicks an email sent 0-7 days before the purchase.
- Attribution is computed from the generated clicks like a platform would: an order is
  credited to the customer's last click in the 7 days before purchase.
- Ad spend is ~10% of the day's real Olist revenue plus a small always-on base, split by
  channel with noise. ROAS computed from it reflects this rule, not real behavior.

Run:  uv run python -m generators.marketing
"""

from __future__ import annotations

import bisect
import csv
from collections import defaultdict
from dataclasses import dataclass
from datetime import UTC, date, datetime, time, timedelta
from decimal import ROUND_HALF_UP, Decimal

from generators.common import (
    SAO_PAULO,
    OlistData,
    daterange,
    iso_utc,
    load_olist,
    rng,
    stable_uuid,
    uniform,
    write_csv,
)
from generators.config import Config, Paths, default_paths
from generators.identity import Identity, Person, load_identity

TABLES = ("campaigns", "email_events", "email_attributions", "ad_spend")
HEADERS = {
    "campaigns": (
        "campaign_id",
        "campaign_name",
        "channel",
        "objective",
        "start_date",
        "end_date",
        "created_at",
    ),
    "email_events": ("event_id", "event_type", "event_ts", "campaign_id", "user_hash", "link_url"),
    "email_attributions": (
        "order_id",
        "user_hash",
        "campaign_id",
        "click_ts",
        "attributed_at",
        "revenue_brl",
        "attribution_model",
    ),
    "ad_spend": ("date", "channel", "campaign_id", "impressions", "clicks", "spend_brl"),
}
PAID_PREFIX = {"paid_search": "ps", "paid_social": "so", "display": "di"}
PAID_LABEL = {"paid_search": "Paid search", "paid_social": "Paid social", "display": "Display"}
UTM = {  # how each channel tags landing URLs
    "email": ("newsletter", "email"),
    "paid_search": ("google", "cpc"),
    "paid_social": ("facebook", "paid_social"),
    "display": ("display_network", "display"),
}
# (cost per click in BRL, click-through rate) used to turn spend into clicks/impressions.
AD_ECONOMICS = {
    "paid_search": (1.20, 0.040),
    "paid_social": (0.80, 0.012),
    "display": (0.50, 0.004),
}
AD_BASE_SPEND_BRL = 30.0  # per day, so always-on campaigns spend even on days without orders
EMAIL_SEND_WEEKDAY, EMAIL_SEND_HOUR = 1, 10  # Tuesday, 10:00 São Paulo
BLACK_FRIDAYS = (date(2016, 11, 25), date(2017, 11, 24))
THEMES = (
    "home & living",
    "beauty & health",
    "tech deals",
    "sports & leisure",
    "gifts",
    "furniture",
    "toys",
    "garden tools",
    "watches",
    "office",
)
CENT = Decimal("0.01")


@dataclass(frozen=True)
class Campaign:
    campaign_id: str
    name: str
    channel: str
    objective: str
    start_at: datetime  # UTC; for email, the send time
    end_date: date


def paid_campaign_id(channel: str, day: date) -> str:
    """Paid campaigns run per channel per quarter. Shared with the usage-log generator so
    sessions arriving from ads carry the same campaign ids as the ad_spend export."""
    return f"{PAID_PREFIX[channel]}_{day.year}q{(day.month - 1) // 3 + 1}"


def utm_link(channel: str, campaign_id: str, path: str = "/") -> str:
    source, medium = UTM[channel]
    return f"https://shop.example.com{path}?utm_source={source}&utm_medium={medium}&utm_campaign={campaign_id}"


def _local(d: date, hour: int) -> datetime:
    return datetime.combine(d, time(hour), tzinfo=SAO_PAULO).astimezone(UTC)


def build_campaigns(cfg: Config) -> tuple[list[Campaign], list[Campaign]]:
    """(email campaigns sorted by send time, paid campaigns)."""
    start, end = cfg.sim_start.date(), cfg.sim_end.date()
    email = []
    for d in daterange(start, end):
        if d.weekday() == EMAIL_SEND_WEEKDAY:
            theme = rng(cfg.seed, "campaign_theme", d.isoformat()).choice(THEMES)
            email.append(
                Campaign(
                    f"em_{d:%Y%m%d}",
                    f"Weekly picks: {theme}",
                    "email",
                    "newsletter",
                    _local(d, EMAIL_SEND_HOUR),
                    d + timedelta(days=6),
                )
            )
    for d in BLACK_FRIDAYS:
        if start <= d < end:
            email.append(
                Campaign(
                    f"em_{d:%Y%m%d}_bf",
                    f"Black Friday {d.year}",
                    "email",
                    "promotion",
                    _local(d, 8),
                    d + timedelta(days=3),
                )
            )
    email.sort(key=lambda c: (c.start_at, c.campaign_id))

    paid = []
    for channel in PAID_PREFIX:
        seen: set[str] = set()
        for d in daterange(start, end):
            cid = paid_campaign_id(channel, d)
            if cid in seen:
                continue
            seen.add(cid)
            q_end = date(d.year + (d.month > 9), (((d.month - 1) // 3 + 1) * 3) % 12 + 1, 1)
            last = min(q_end, end) - timedelta(days=1)
            name = f"{PAID_LABEL[channel]} always-on {d.year} Q{(d.month - 1) // 3 + 1}"
            paid.append(Campaign(cid, name, channel, "acquisition", _local(d, 0), last))
    return email, paid


# --------------------------------------------------------------------------------------
# Email
# --------------------------------------------------------------------------------------


def forced_clicks(
    olist: OlistData, identity: Identity, email: list[Campaign], cfg: Config
) -> dict[str, dict[str, datetime]]:
    """{campaign_id: {customer_unique_id: purchase_utc}} for clicks that precede real orders."""
    send_times = [c.start_at for c in email]
    window = timedelta(days=cfg.attribution_window_days)
    out: dict[str, dict[str, datetime]] = defaultdict(dict)
    for order in olist.orders:
        person = identity.customers[order.customer_unique_id]
        latest_send = order.purchase_utc - timedelta(hours=1)
        if person.opt_in_at is None or person.opt_in_at > latest_send:
            continue  # not subscribed yet when this order was placed
        if uniform(cfg.seed, "forced_click", order.order_id) >= cfg.email_forced_click_order_share:
            continue
        i = bisect.bisect_right(send_times, latest_send) - 1
        if i < 0 or email[i].start_at < max(order.purchase_utc - window, person.opt_in_at):
            continue  # no campaign went out in the window
        cid, uid = email[i].campaign_id, person.person_id
        out[cid][uid] = min(out[cid].get(uid, order.purchase_utc), order.purchase_utc)
    return out


def build_email_events(
    identity: Identity, email: list[Campaign], forced: dict[str, dict[str, datetime]], cfg: Config
) -> list[tuple]:
    """Rows (event_id, type, ts, campaign_id, user_hash, link_url), campaign by campaign in
    send order, because an unsubscribe changes who receives later campaigns."""
    subscribers = sorted(
        (p for p in identity.all_people() if p.opt_in_at), key=lambda p: (p.opt_in_at, p.person_id)
    )
    opt_ins = [p.opt_in_at for p in subscribers]
    unsubscribed_at: dict[str, datetime] = {}
    rows: list[tuple] = []

    def emit(kind: str, ts: datetime, c: Campaign, p: Person, link: str = "") -> None:
        if ts < cfg.sim_end:
            event_id = stable_uuid(cfg.seed, "email_event", f"{c.campaign_id}|{p.person_id}|{kind}")
            rows.append((event_id, kind, ts, c.campaign_id, p.email_sha256, link))

    for c in email:
        cr = rng(cfg.seed, "campaign", c.campaign_id)
        audience_share = cr.uniform(*cfg.email_audience_share_range)
        open_rate = min(0.5, max(0.05, cr.gauss(cfg.email_open_rate_mean, 0.04)))
        link = utm_link("email", c.campaign_id)
        must_click = forced.get(c.campaign_id, {})
        for p in subscribers[: bisect.bisect_right(opt_ins, c.start_at)]:
            unsub = unsubscribed_at.get(p.person_id)
            if unsub is not None and unsub <= c.start_at:
                continue
            purchase = must_click.get(p.person_id)
            key = f"{c.campaign_id}|{p.person_id}"
            if purchase is None and uniform(cfg.seed, "email_audience", key) >= audience_share:
                continue
            r = rng(cfg.seed, "email_send", key)
            sent = (c.start_at + timedelta(seconds=r.uniform(0, 1800))).replace(microsecond=0)
            emit("send", sent, c, p)
            if purchase is not None:  # opens and clicks before the real purchase
                clicked = sent + (purchase - sent) * r.uniform(0.05, 0.9)
                opened = sent + (clicked - sent) * r.uniform(0.2, 0.95)
                emit("open", opened.replace(microsecond=0), c, p)
                emit("click", clicked.replace(microsecond=0) + timedelta(seconds=1), c, p, link)
                continue
            opened = None
            if r.random() < open_rate:
                opened = sent + timedelta(hours=min(168.0, r.expovariate(1 / 18)))
                opened = opened.replace(microsecond=0) + timedelta(seconds=1)
                emit("open", opened, c, p)
                if r.random() < cfg.email_click_given_open:
                    clicked = opened + timedelta(seconds=round(5 + r.expovariate(1 / 300)))
                    emit("click", clicked, c, p, link)
            if r.random() < cfg.email_unsubscribe_rate:
                unsub_ts = (opened or sent) + timedelta(minutes=round(r.uniform(1, 60)))
                emit("unsubscribe", unsub_ts, c, p)
                unsubscribed_at[p.person_id] = unsub_ts
    rows.sort(key=lambda row: (row[2], row[0]))
    return rows


def build_attributions(
    olist: OlistData, identity: Identity, events: list[tuple], cfg: Config
) -> list[tuple]:
    """Last click by the same hash in the 7 days before purchase gets the credit."""
    clicks: dict[str, list[tuple[datetime, str]]] = defaultdict(list)
    for _id, kind, ts, cid, user_hash, _link in events:
        if kind == "click":
            clicks[user_hash].append((ts, cid))
    window = timedelta(days=cfg.attribution_window_days)
    rows = []
    for order in olist.orders:
        user_hash = identity.customers[order.customer_unique_id].email_sha256
        history = clicks.get(user_hash)
        if not history:
            continue
        i = bisect.bisect_left(history, (order.purchase_utc, "")) - 1  # strictly before
        if i >= 0 and history[i][0] >= order.purchase_utc - window:
            click_ts, cid = history[i]
            revenue = olist.payment_total_by_order.get(order.order_id, Decimal(0))
            rows.append(
                (
                    order.order_id,
                    user_hash,
                    cid,
                    click_ts,
                    order.purchase_utc,
                    revenue.quantize(CENT),
                    "last_click_7d",
                )
            )
    rows.sort(key=lambda row: (row[4], row[0]))
    return rows


# --------------------------------------------------------------------------------------
# Ad spend
# --------------------------------------------------------------------------------------


def build_ad_spend(olist: OlistData, cfg: Config) -> list[tuple]:
    revenue: dict[date, float] = defaultdict(float)
    for order in olist.orders:
        revenue[order.purchase_utc.date()] += float(
            olist.payment_total_by_order.get(order.order_id, 0)
        )
    rows = []
    for d in daterange(cfg.sim_start.date(), cfg.sim_end.date()):
        r = rng(cfg.seed, "ad_spend", d.isoformat())
        total = cfg.ad_spend_share_of_revenue * revenue[d] + AD_BASE_SPEND_BRL
        for channel, share in cfg.ad_channel_shares:
            spend = total * share * r.uniform(0.8, 1.2)
            cpc, ctr = AD_ECONOMICS[channel]
            clicks = max(0, round(spend / (cpc * r.uniform(0.85, 1.15))))
            impressions = max(clicks, round(clicks / (ctr * r.uniform(0.8, 1.2))))
            spend_brl = Decimal(spend).quantize(CENT, rounding=ROUND_HALF_UP)
            rows.append((d, channel, paid_campaign_id(channel, d), impressions, clicks, spend_brl))
    return rows


# --------------------------------------------------------------------------------------
# Output
# --------------------------------------------------------------------------------------


def _fmt(value: object) -> object:
    return iso_utc(value) if isinstance(value, datetime) else value


def write_daily(paths: Paths, table: str, rows_by_day: dict[str, list[tuple]], cfg: Config) -> int:
    total = 0
    for d in daterange(cfg.sim_start.date(), cfg.sim_end.date()):
        day = d.isoformat()
        rows = rows_by_day.get(day, [])
        path = paths.marketing / table / f"dt={day}" / f"{table}_{day}.csv"
        total += write_csv(path, HEADERS[table], ([_fmt(v) for v in row] for row in rows))
    return total


def run(olist: OlistData, paths: Paths, cfg: Config) -> dict[str, int]:
    identity = load_identity(paths)
    email, paid = build_campaigns(cfg)
    events = build_email_events(identity, email, forced_clicks(olist, identity, email, cfg), cfg)
    attributions = build_attributions(olist, identity, events, cfg)
    ad_spend = build_ad_spend(olist, cfg)

    by_day: dict[str, dict[str, list[tuple]]] = {t: defaultdict(list) for t in TABLES}
    for c in email + paid:
        by_day["campaigns"][c.start_at.date().isoformat()].append(
            (
                c.campaign_id,
                c.name,
                c.channel,
                c.objective,
                c.start_at.astimezone(SAO_PAULO).date(),
                c.end_date,
                c.start_at,
            )
        )
    for row in events:
        by_day["email_events"][row[2].date().isoformat()].append(row)
    for row in attributions:
        by_day["email_attributions"][row[4].date().isoformat()].append(row)
    for row in ad_spend:
        by_day["ad_spend"][row[0].isoformat()].append(row)
    return {table: write_daily(paths, table, by_day[table], cfg) for table in TABLES}


def read_daily(paths: Paths, table: str) -> list[dict[str, str]]:
    """All rows of one marketing table, in day order (used by usage logs and validation)."""
    rows: list[dict[str, str]] = []
    for path in sorted((paths.marketing / table).glob("dt=*/*.csv")):
        with open(path, newline="", encoding="utf-8") as fh:
            rows.extend(csv.DictReader(fh))
    return rows


def parse_utc(value: str) -> datetime:
    return datetime.strptime(value, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=UTC)


def main() -> None:
    paths = default_paths()
    print(f"marketing: {run(load_olist(paths.olist), paths, Config())}")


if __name__ == "__main__":
    main()
