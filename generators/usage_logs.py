"""Product usage logs: clickstream events, tied to real orders and marketing clicks.

Writes gzip JSON lines to data/landing/usage_logs/dt=YYYY-MM-DD/part-<YYYY-MM>.jsonl.gz,
partitioned by the event's UTC date. Raw events stay in files (a Snowflake stage later);
only Spark's sessions and daily aggregates become Snowflake tables (Phase 3).

What gets generated:
- checkout      one per real order: views of the order's products, add_to_cart,
                begin_checkout, login, then `purchase` at the order's real timestamp (UTC)
- pre_purchase  Poisson(2) sessions in the 14 days before each order
- browse        Poisson sessions over each customer's active window
- email_click   one session per email click in the marketing export, landing with utm tags
- anon          visitors who never log in; the scale knob that fills up to --target-events

Identity rules: every event has a device_id; only `login` events carry
user_hash = sha256(lower(email)). A customer can only log in once their account exists
(from their first checkout), so earlier sessions stay anonymous until the device is linked.

There is no session_id. Phase 3's Spark job has to infer sessions from device_id and a
30-minute inactivity gap; ~1% of within-session gaps are 20-40 minutes, sessions cross
midnight, and logins happen mid-session, to give that job real edge cases.

How it scales: the parent process plans customer sessions (cheap); workers render events
month by month (expensive) and each writes files named after its month, so no two workers
touch the same file. Every session draws from its own seeded generator, so the output is
byte-identical whatever the worker count. Changing --target-events only adds or removes
anonymous visitors; customer events never change.

Run:  uv run python -m generators.usage_logs --target-events 20000000
"""

from __future__ import annotations

import argparse
import bisect
import dataclasses
import gzip
import io
import json
import os
import shutil
from collections import Counter, defaultdict
from concurrent.futures import ProcessPoolExecutor
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta
from pathlib import Path

from generators import marketing
from generators.common import (
    SAO_PAULO,
    OlistData,
    Order,
    daterange,
    day_str,
    iso_ms,
    load_olist,
    poisson,
    rng,
    stable_uuid,
    to_ms,
    uniform,
    weighted_choice,
)
from generators.config import Config, Paths, default_paths
from generators.identity import Device, Identity, Person, load_identity

HOUR = 3_600_000
DAY = 24 * HOUR
LOGIN_SLACK_MS = 2 * HOUR  # the first checkout creates the account; allow its session
# Local hour-of-day traffic shape: quiet at night, peaks late morning and evening.
HOUR_CUM = tuple(
    sum((1, .6, .4, .3, .3, .4, .8, 1.5, 2.5, 3.5, 4, 4.2, 4, 3.8, 3.8, 3.8, 3.9, 4, 4.2,
         4.8, 5.2, 5, 3.8, 2.2)[: h + 1])
    for h in range(24)
)  # fmt: skip
BODY_TYPES = ("product_view", "page_view", "search", "add_to_cart", "remove_from_cart")
BODY_CUM = (0.55, 0.75, 0.90, 0.97, 1.0)
BODY_EVENTS_MEAN = 4.0  # body = 1 + Poisson(4) events after the landing page
EXPECTED_ANON_EVENTS_PER_VISITOR = 15.0  # (1 + 1.5) sessions x ~6 events; sizes anon traffic


@dataclass(frozen=True, slots=True)
class SessionPlan:
    """Everything needed to render one session. Kept small: ~1M of these are planned."""

    anchor_ms: int  # session start, or its end (purchase) for checkout sessions
    anchor_is_end: bool
    key: str  # seeds the session's own random generator
    kind: str
    device_id: str
    platform: str
    n_body: int
    login: str  # "none" | "mid" | "checkout"
    user_hash: str | None  # set only if this session logs in
    products: tuple[str, ...] = ()  # products the session must show (checkout, pre_purchase)
    order_id: str | None = None
    utm: tuple[str, str, str] | None = None  # (source, medium, campaign)

    @property
    def n_events(self) -> int:
        n = 1 + self.n_body + (self.login != "none")
        if self.kind == "checkout":  # view + add per product, begin_checkout, purchase
            n += 2 * len(self.products) + 2
        return n


@dataclass
class Context:
    """Read-only data every worker needs. Sent once per worker process."""

    cfg: Config
    out_dir: Path
    popular_products: list[str]  # one entry per order item: sampling is popularity-weighted
    category_by_product: dict[str, str]
    traffic_days: list[date]  # anonymous first visits follow daily order volume
    traffic_cum: list[float]
    start_ms: int
    end_ms: int
    _midnight: dict[date, int] = dataclasses.field(default_factory=dict)

    def local_midnight_ms(self, d: date) -> int:
        """UTC ms of local midnight. Uses the day's noon offset: synthetic sessions don't
        need minute-exact handling of the DST switch, and caching makes this cheap."""
        ms = self._midnight.get(d)
        if ms is None:
            noon = datetime.combine(d, time(12), tzinfo=SAO_PAULO)
            ms = to_ms(noon) - 12 * HOUR
            self._midnight[d] = ms
        return ms

    def diurnal_ms(self, r, d: date) -> int:
        hour = r.choices(range(24), cum_weights=HOUR_CUM)[0]
        return self.local_midnight_ms(d) + hour * HOUR + r.randrange(HOUR)

    def paid_utm(self, r, d: date) -> tuple[str, str, str] | None:
        if r.random() >= self.cfg.paid_traffic_share:
            return None
        channel = weighted_choice(r, self.cfg.ad_channel_shares)
        source, medium = marketing.UTM[channel]
        return (source, medium, marketing.paid_campaign_id(channel, d))

    def anon_first_day(self, i: int) -> date:
        u = uniform(self.cfg.seed, "anon_first_day", i) * self.traffic_cum[-1]
        return self.traffic_days[bisect.bisect_right(self.traffic_cum, u)]

    def in_window(self, start_ms: int) -> bool:
        return self.start_ms <= start_ms < self.end_ms - LOGIN_SLACK_MS


def build_context(olist: OlistData, paths: Paths, cfg: Config) -> Context:
    days = list(daterange(cfg.sim_start.date(), cfg.sim_end.date() - timedelta(days=1)))
    orders_per_day = Counter(o.purchase_local.date() for o in olist.orders)
    floor = 0.05 * len(olist.orders) / len(days)  # some traffic even on days without orders
    cum, total = [], 0.0
    for d in days:
        total += orders_per_day.get(d, 0) + floor
        cum.append(total)
    return Context(
        cfg=cfg,
        out_dir=paths.usage_logs,
        popular_products=[
            it.product_id for o in olist.orders for it in olist.items_by_order.get(o.order_id, [])
        ],
        category_by_product=olist.category_by_product,
        traffic_days=days,
        traffic_cum=cum,
        start_ms=to_ms(cfg.sim_start),
        end_ms=to_ms(cfg.sim_end),
    )


# --------------------------------------------------------------------------------------
# Planning
# --------------------------------------------------------------------------------------


def _n_body(r) -> int:
    return 1 + min(poisson(r, BODY_EVENTS_MEAN), 40)


def _pick_device(r, devices: list[Device], cfg: Config) -> Device:
    return r.choices(devices, weights=cfg.devices_per_customer_weights[: len(devices)])[0]


def plan_customer(
    ctx: Context, person: Person, devices: list[Device], orders: list[Order], olist: OlistData
) -> list[SessionPlan]:
    cfg, plans = ctx.cfg, []
    login_from = to_ms(orders[0].purchase_utc) - LOGIN_SLACK_MS  # account exists from here

    for order in orders:
        r = rng(cfg.seed, "usage_order", order.order_id)
        items = olist.items_by_order.get(order.order_id, [])
        products = tuple(dict.fromkeys(it.product_id for it in items))
        purchase_ms = to_ms(order.purchase_utc)
        dev = _pick_device(r, devices, cfg)
        plans.append(
            SessionPlan(
                purchase_ms,
                True,
                f"co|{order.order_id}",
                "checkout",
                dev.device_id,
                dev.platform,
                r.randrange(4),
                "checkout",
                person.email_sha256,
                products,
                order.order_id,
                ctx.paid_utm(r, order.purchase_utc.date()),
            )
        )
        for j in range(poisson(r, cfg.pre_purchase_sessions_mean)):
            d = (
                order.purchase_local - timedelta(days=r.randrange(cfg.pre_purchase_window_days))
            ).date()
            start = ctx.diurnal_ms(r, d)
            while start > purchase_ms - LOGIN_SLACK_MS:
                start -= DAY
            dev = _pick_device(r, devices, cfg)
            logs_in = start >= login_from and r.random() < cfg.pre_purchase_login_rate
            plan = SessionPlan(
                start,
                False,
                f"pp|{order.order_id}|{j}",
                "pre_purchase",
                dev.device_id,
                dev.platform,
                _n_body(r),
                "mid" if logs_in else "none",
                person.email_sha256 if logs_in else None,
                products,
                None,
                ctx.paid_utm(r, d),
            )
            if ctx.in_window(start):  # decided after all draws, so later draws don't shift
                plans.append(plan)

    r = rng(cfg.seed, "usage_browse", person.person_id)
    first = orders[0].purchase_local.date() - timedelta(days=cfg.browse_window_days_before_first)
    last = orders[-1].purchase_local.date() + timedelta(days=cfg.browse_window_days_after_last)
    n_days = (last - first).days
    for j in range(poisson(r, cfg.browse_sessions_per_day * n_days)):
        d = first + timedelta(days=r.randrange(n_days))
        start = ctx.diurnal_ms(r, d)
        dev = _pick_device(r, devices, cfg)
        logs_in = start >= login_from and r.random() < cfg.browse_login_rate
        plan = SessionPlan(
            start,
            False,
            f"br|{person.person_id}|{j}",
            "browse",
            dev.device_id,
            dev.platform,
            _n_body(r),
            "mid" if logs_in else "none",
            person.email_sha256 if logs_in else None,
            utm=ctx.paid_utm(r, d),
        )
        if ctx.in_window(start):
            plans.append(plan)
    return plans


def plan_click(
    ctx: Context,
    click_ms: int,
    campaign_id: str,
    person: Person,
    devices: list[Device],
    login_from: int | None,
) -> SessionPlan:
    """The session an email click opens: lands a few seconds later with utm tags."""
    r = rng(ctx.cfg.seed, "usage_click", f"{campaign_id}|{person.person_id}")
    dev = _pick_device(r, devices, ctx.cfg)
    start = click_ms + r.randint(1000, 4000)
    logs_in = (
        login_from is not None and start >= login_from and r.random() < ctx.cfg.browse_login_rate
    )
    return SessionPlan(
        start,
        False,
        f"ec|{campaign_id}|{person.person_id}",
        "email_click",
        dev.device_id,
        dev.platform,
        _n_body(r),
        "mid" if logs_in else "none",
        person.email_sha256 if logs_in else None,
        utm=("newsletter", "email", campaign_id),
    )


def plan_anon(ctx: Context, i: int) -> list[SessionPlan]:
    cfg = ctx.cfg
    r = rng(cfg.seed, "anon", i)
    device_id = stable_uuid(cfg.seed, "anon_device", i)
    platform = weighted_choice(r, cfg.platform_weights)
    first = ctx.anon_first_day(i)
    plans = []
    for j in range(1 + poisson(r, cfg.anon_extra_sessions_mean)):
        d = first if j == 0 else first + timedelta(days=r.randrange(cfg.anon_revisit_window_days))
        start = ctx.diurnal_ms(r, d)
        plan = SessionPlan(
            start,
            False,
            f"an|{i}|{j}",
            "anon",
            device_id,
            platform,
            _n_body(r),
            "none",
            None,
            utm=ctx.paid_utm(r, d),
        )
        if ctx.in_window(start):
            plans.append(plan)
    return plans


# --------------------------------------------------------------------------------------
# Rendering
# --------------------------------------------------------------------------------------


def draw_gap_ms(r, long_gap_rate: float) -> int:
    """Time between two events of one session: usually seconds, capped at 15 minutes;
    occasionally 20-40 minutes, which straddles the 30-minute sessionization timeout."""
    if r.random() < long_gap_rate:
        return r.randint(20 * 60_000, 40 * 60_000)
    return min(15 * 60_000, 2000 + round(r.expovariate(1 / 40_000)))


def _category_slug(ctx: Context, product_id: str) -> str:
    return ctx.category_by_product.get(product_id) or "misc"


def _body_event(ctx: Context, plan: SessionPlan, r) -> tuple:
    kind = r.choices(BODY_TYPES, cum_weights=BODY_CUM)[0]
    if plan.kind == "pre_purchase" and plan.products and kind != "search" and r.random() < 0.6:
        product = r.choice(plan.products)  # researching what they'll buy
    else:
        product = r.choice(ctx.popular_products)
    if kind == "product_view":
        return ("product_view", f"/p/{product}", product, None)
    if kind in ("add_to_cart", "remove_from_cart"):
        return (kind, "/cart", product, None)
    if kind == "page_view":
        return ("page_view", f"/c/{_category_slug(ctx, product)}", None, None)
    query = _category_slug(ctx, product).replace("_", " ")
    return ("search", "/search", None, query)


def _landing(ctx: Context, plan: SessionPlan, r) -> tuple:
    roll = r.random()
    product = r.choice(plan.products or ctx.popular_products)
    if roll < (0.2 if plan.utm else 0.6):
        return ("page_view", "/", None, None)
    if roll < 0.85:
        return ("page_view", f"/c/{_category_slug(ctx, product)}", None, None)
    return ("page_view", f"/p/{product}", product, None)


def render(ctx: Context, plan: SessionPlan) -> list[tuple[int, str]]:
    """[(event_ms, json_line)] for one session."""
    r = rng(ctx.cfg.seed, "session", plan.key)
    n = plan.n_events
    gaps = [draw_gap_ms(r, ctx.cfg.long_gap_rate) for _ in range(n - 1)]
    t = plan.anchor_ms - sum(gaps) if plan.anchor_is_end else plan.anchor_ms
    times = [t]
    for g in gaps:
        t += g
        times.append(t)

    specs = [_landing(ctx, plan, r)] + [_body_event(ctx, plan, r) for _ in range(plan.n_body)]
    if plan.kind == "checkout":
        for p in plan.products:
            specs += [("product_view", f"/p/{p}", p, None), ("add_to_cart", "/cart", p, None)]
        specs += [
            ("begin_checkout", "/checkout", None, None),
            ("login", "/login", None, None),
            ("purchase", "/checkout/confirmation", None, None),
        ]
    elif plan.login == "mid":
        specs.insert(r.randint(1, len(specs)), ("login", "/login", None, None))  # never first
    assert len(specs) == n, (plan.key, len(specs), n)

    out = []
    for i, ((kind, url, product, query), ts) in enumerate(zip(specs, times, strict=True)):
        event = {
            "event_id": f"{r.getrandbits(128):032x}",
            "event_ts": iso_ms(ts),
            "device_id": plan.device_id,
            "platform": plan.platform,
            "event_type": kind,
            "page_url": url,
        }
        if product:
            event["product_id"] = product
        if query:
            event["search_query"] = query
        if kind == "login":
            event["user_hash"] = plan.user_hash
        elif kind == "purchase":
            event["order_id"] = plan.order_id
        if i == 0 and plan.utm:
            event["utm_source"], event["utm_medium"], event["utm_campaign"] = plan.utm
        out.append((ts, json.dumps(event, separators=(",", ":"))))
    return out


_CTX: Context | None = None


def _init_worker(ctx: Context) -> None:
    global _CTX
    _CTX = ctx


def render_month(task: tuple[str, list[SessionPlan], list[int]]) -> Counter:
    """Render every session assigned to one month label; write part-<label> files."""
    label, plans, anon_ids = task
    ctx = _CTX
    assert ctx is not None
    plans = plans + [p for i in anon_ids for p in plan_anon(ctx, i)]
    plans.sort(key=lambda p: (p.anchor_ms, p.key))  # roughly time-ordered files

    writers: dict[str, tuple] = {}
    stats: Counter = Counter()
    try:
        for plan in plans:
            stats[f"sessions_{plan.kind}"] += 1
            for ts, line in render(ctx, plan):
                if not ctx.start_ms <= ts < ctx.end_ms:
                    stats["events_outside_window"] += 1
                    continue
                day = day_str(ts)
                if day not in writers:
                    path = ctx.out_dir / f"dt={day}" / f"part-{label}.jsonl.gz"
                    path.parent.mkdir(parents=True, exist_ok=True)
                    raw = open(path, "wb")  # noqa: SIM115 - closed in the finally block
                    # mtime=0 and no filename in the gzip header: byte-identical reruns.
                    gz = gzip.GzipFile(
                        filename="", mode="wb", fileobj=raw, compresslevel=6, mtime=0
                    )
                    writers[day] = (raw, gz, io.BufferedWriter(gz, buffer_size=1 << 20))
                    stats["files"] += 1
                writers[day][2].write(line.encode() + b"\n")
                stats["events"] += 1
    finally:
        for raw, _gz, buffered in writers.values():
            buffered.close()  # flushes and closes the GzipFile (which leaves `raw` open)
            raw.close()
    return stats


# --------------------------------------------------------------------------------------
# Orchestration
# --------------------------------------------------------------------------------------


def _sampled(cfg: Config, person_id: str) -> bool:
    return uniform(cfg.seed, "usage_sample", person_id) * 100 < cfg.usage_customer_sample_pct


def plan_all(olist: OlistData, identity: Identity, paths: Paths, ctx: Context) -> list[SessionPlan]:
    cfg = ctx.cfg
    plans: list[SessionPlan] = []
    for uid in olist.customer_unique_ids:
        if _sampled(cfg, uid):
            plans += plan_customer(
                ctx,
                identity.customers[uid],
                identity.devices_by_owner[uid],
                olist.orders_by_customer[uid],
                olist,
            )
    people = identity.person_by_hash()
    for row in marketing.read_daily(paths, "email_events"):
        if row["event_type"] != "click":
            continue
        person = people[row["user_hash"]]
        if not _sampled(cfg, person.person_id):
            continue
        login_from = (
            to_ms(olist.first_purchase_utc(person.person_id)) - LOGIN_SLACK_MS
            if person.kind == "customer"
            else None
        )
        plan = plan_click(
            ctx,
            to_ms(marketing.parse_utc(row["event_ts"])),
            row["campaign_id"],
            person,
            identity.devices_by_owner[person.person_id],
            login_from,
        )
        if ctx.in_window(plan.anchor_ms):
            plans.append(plan)
    return plans


def run(olist: OlistData, paths: Paths, cfg: Config, workers: int = 0) -> dict[str, int]:
    identity = load_identity(paths)
    ctx = build_context(olist, paths, cfg)
    plans = plan_all(olist, identity, paths, ctx)
    customer_events = sum(p.n_events for p in plans)
    n_anon = max(
        0, round((cfg.usage_target_events - customer_events) / EXPECTED_ANON_EVENTS_PER_VISITOR)
    )

    by_label: dict[str, list[SessionPlan]] = defaultdict(list)
    for p in plans:
        by_label[day_str(p.anchor_ms)[:7]].append(p)
    anon_by_label: dict[str, list[int]] = defaultdict(list)
    for i in range(n_anon):
        anon_by_label[ctx.anon_first_day(i).isoformat()[:7]].append(i)
    labels = sorted(set(by_label) | set(anon_by_label))
    tasks = [(lab, by_label.get(lab, []), anon_by_label.get(lab, [])) for lab in labels]
    tasks.sort(key=lambda t: -(len(t[1]) + 2.5 * len(t[2])))  # biggest first: better balance

    if paths.usage_logs.exists():
        shutil.rmtree(paths.usage_logs)  # part names depend on the run; never mix runs
    paths.usage_logs.mkdir(parents=True)

    workers = workers or max(1, (os.cpu_count() or 2) - 1)
    totals: Counter = Counter()
    if workers == 1:
        _init_worker(ctx)
        for task in tasks:
            totals.update(render_month(task))
    else:
        with ProcessPoolExecutor(workers, initializer=_init_worker, initargs=(ctx,)) as pool:
            for stats in pool.map(render_month, tasks):
                totals.update(stats)
    # A daily export is delivered every day, even with no events: an empty dt= folder.
    # Readers (Spark, the stage loader) treat a missing folder as "not delivered yet", so
    # small samples (CI) must not leave gaps. At full scale every day has events anyway.
    day = cfg.sim_start.date()
    while day < cfg.sim_end.date():
        (paths.usage_logs / f"dt={day}").mkdir(exist_ok=True)
        day += timedelta(days=1)
    return {
        "usage_events": totals["events"],
        "usage_files": totals["files"],
        "usage_anon_visitors": n_anon,
        "usage_customer_events_planned": customer_events,
        **{k: v for k, v in sorted(totals.items()) if k.startswith("sessions_")},
    }


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Generate product usage logs")
    parser.add_argument("--target-events", type=int, default=Config.usage_target_events)
    parser.add_argument(
        "--customer-sample-pct", type=float, default=Config.usage_customer_sample_pct
    )
    parser.add_argument("--workers", type=int, default=0, help="0 = number of CPUs - 1")
    args = parser.parse_args(argv)
    cfg = dataclasses.replace(
        Config(),
        usage_target_events=args.target_events,
        usage_customer_sample_pct=args.customer_sample_pct,
    )
    paths = default_paths()
    print(f"usage_logs: {run(load_olist(paths.olist), paths, cfg, args.workers)}")


if __name__ == "__main__":
    main()
