"""Support tickets, tied to real Olist orders.

Writes:
  data/generated/helpdesk/tickets.jsonl     what the mock helpdesk API serves
  data/generated/truth/ticket_labels.csv    trigger/topic/severity per ticket (NOT served)

Rules (parameters in Config):
- At most one ticket per order.
- Trigger: delivered after the estimated date, or a review score <= 2, plus a random
  baseline share of the remaining orders.
- Topic follows the trigger; created_at follows the event that caused it.
- Lifecycle: agent reply after hours, solved after 1-7 days, closed 4 days later.
  Anything after the end of the simulated world is cut off, so recent tickets stay open.
- The requester email is the identifier. A small share carries case/whitespace noise,
  so the warehouse has to normalize before matching.

Run:  uv run python -m generators.tickets
"""

from __future__ import annotations

import json
import random
from dataclasses import dataclass, field
from datetime import datetime, timedelta

from generators import ticket_templates as T
from generators.common import (
    OlistData,
    Order,
    Review,
    iso_utc,
    load_olist,
    local_to_utc,
    rng,
    uniform,
    weighted_choice,
    write_csv,
)
from generators.config import Config, Paths, default_paths
from generators.identity import Identity, Person, load_identity
from generators.names import AGENT_NAMES

LOW_REVIEW_TOPICS = (
    "product_quality",
    "damaged_item",
    "wrong_item",
    "missing_item",
    "refund_request",
)
BASELINE_TOPICS = (
    "order_status",
    "payment_question",
    "invoice_request",
    "address_change",
    "return_request",
)
CHANNELS = (("email", 0.45), ("web", 0.30), ("chat", 0.15), ("phone", 0.10))
SEVERITIES = ("neutral", "mild", "frustrated", "angry")
PRIORITY_BY_SEVERITY = {"neutral": "low", "mild": "normal", "frustrated": "normal", "angry": "high"}
# Chance that a satisfaction rating, when given, is "bad".
P_BAD_RATING = {
    "late_delivery": 0.35,
    "low_review": 0.5,
    "late_and_low_review": 0.6,
    "baseline": 0.1,
}
LABEL_HEADER = (
    "ticket_id",
    "order_id",
    "customer_unique_id",
    "trigger",
    "topic",
    "severity",
    "email_noise",
)


@dataclass
class Draft:
    """A ticket before ticket_ids are assigned (they follow created_at order)."""

    order: Order
    trigger: str
    topic: str
    severity: str
    created_at: datetime
    body: dict = field(default_factory=dict)
    comments: list[tuple[datetime, str, str, str]] = field(default_factory=list)
    email_noise: bool = False


# --------------------------------------------------------------------------------------
# Decisions
# --------------------------------------------------------------------------------------


def lowest_review(reviews: list[Review]) -> Review | None:
    """Orders can have several reviews; the worst one drives the ticket."""
    return min(reviews, key=lambda r: (r.score, r.created_local, r.review_id)) if reviews else None


def decide_trigger(order: Order, review: Review | None, cfg: Config) -> str | None:
    low = review is not None and review.score <= 2
    if order.is_late and low:
        return "late_and_low_review"
    if order.is_late:
        return "late_delivery"
    if low:
        return "low_review"
    if uniform(cfg.seed, "ticket_baseline", order.order_id) < cfg.ticket_baseline_rate:
        return "baseline"
    return None


def decide_severity(trigger: str, order: Order, review: Review | None) -> str:
    if trigger == "baseline":
        return "neutral"
    if trigger == "low_review":
        assert review is not None
        return "angry" if review.score == 1 else "frustrated"
    days = order.days_late
    level = 1 if days <= 3 else 2 if days <= 10 else 3  # mild / frustrated / angry
    if trigger == "late_and_low_review":
        level = min(level + 1, 3)
    return SEVERITIES[level]


def decide_created_at(
    trigger: str, order: Order, review: Review | None, r: random.Random
) -> datetime:
    if trigger in ("late_delivery", "late_and_low_review"):
        # The customer writes once the promised date has passed.
        created = local_to_utc(order.estimated_local) + timedelta(hours=r.uniform(6, 72))
    elif trigger == "low_review":
        assert review is not None
        created = local_to_utc(review.created_local) + timedelta(hours=r.uniform(-24, 48))
        created = max(created, order.purchase_utc + timedelta(hours=1))
    else:
        created = order.purchase_utc + timedelta(hours=r.uniform(1, 240))
    return created.replace(microsecond=0)


def noisy_email(email: str, r: random.Random) -> str:
    """Realistic ways a requester email differs from the canonical form."""
    local, domain = email.split("@")
    variant = r.randrange(4)
    if variant == 0:
        return f"{local.title()}@{domain}"  # Joao.Silva@example.com
    if variant == 1:
        return email.upper()  # JOAO.SILVA@EXAMPLE.COM
    if variant == 2:
        return f" {email} "  # pasted with surrounding spaces
    return f"{local[0].upper()}{local[1:]}@{domain.capitalize()} "


# --------------------------------------------------------------------------------------
# Text and lifecycle
# --------------------------------------------------------------------------------------


def _render(template: str, slots: dict[str, str]) -> str:
    text = template.format(**slots)
    return text[0].upper() + text[1:]


def _slots(
    order: Order,
    person: Person,
    olist: OlistData,
    order_ref: str | None,
    agent: str,
    days_late: int,
) -> dict[str, str]:
    items = olist.items_by_order.get(order.order_id, [])
    category = olist.category_by_product.get(items[0].product_id, "") if items else ""
    est = order.estimated_local
    return {
        "first_name": person.first_name,
        "order_phrase": f"my order #{order_ref}" if order_ref else "my order",
        "category": f"{category.replace('_', ' ')} product" if category else "product",
        "days_late": str(days_late),
        "estimated_date": f"{T.MONTHS[est.month - 1]} {est.day}",
        "agent_name": agent,
    }


def _opening(draft: Draft, slots: dict[str, str], r: random.Random) -> str:
    order, sev = draft.order, draft.severity
    if draft.topic == "delivery_delay":
        delivered = order.delivered_local and local_to_utc(order.delivered_local)
        pool = (
            T.DELIVERY_ARRIVED_LATE
            if delivered and delivered <= draft.created_at
            else (T.DELIVERY_WAITING)
        )
        return _render(r.choice(pool[sev]), slots)
    if draft.topic in T.COMPLAINT_OPENINGS:
        return _render(r.choice(T.COMPLAINT_OPENINGS[draft.topic][sev]), slots)
    return _render(r.choice(T.BASELINE_OPENINGS[draft.topic]), slots)


def build_comments(
    draft: Draft, slots: dict[str, str], agent: str, r: random.Random
) -> tuple[list[tuple[datetime, str, str, str]], datetime]:
    """Full conversation (ignoring the end of the simulated world) and the solve time."""
    created, sev, topic = draft.created_at, draft.severity, draft.topic
    customer = slots["first_name"]
    comments = [(created, "customer", customer, _opening(draft, slots, r))]

    first_reply = created + timedelta(hours=min(72.0, 0.25 + r.expovariate(1 / 6)))
    replies = T.AGENT_FIRST_REPLIES.get(topic, T.AGENT_FIRST_REPLIES["default"])
    comments.append((first_reply, "agent", agent, _render(r.choice(replies), slots)))

    solved = created + timedelta(days=r.uniform(1, 7))
    solved = max(solved, first_reply + timedelta(hours=2))
    n_follow_ups = r.choices(
        (0, 1, 2), weights=(0.3, 0.4, 0.3) if sev == "angry" else (0.6, 0.3, 0.1)
    )[0]
    window = (solved - first_reply).total_seconds()
    for t in sorted(r.uniform(0.1, 0.8) * window for _ in range(n_follow_ups)):
        asked = first_reply + timedelta(seconds=t)
        comments.append((asked, "customer", customer, r.choice(T.CUSTOMER_FOLLOW_UPS[sev])))
        answered = asked + timedelta(hours=r.uniform(1, 8))
        if answered < solved:
            comments.append(
                (answered, "agent", agent, _render(r.choice(T.AGENT_FOLLOW_UPS), slots))
            )
    resolution = _render(r.choice(T.AGENT_RESOLUTIONS[topic]), slots)
    comments.append((solved, "agent", agent, resolution))
    comments = [(ts.replace(microsecond=0), *rest) for ts, *rest in comments]
    comments.sort(key=lambda c: c[0])
    return comments, solved.replace(microsecond=0)


def make_ticket(order: Order, olist: OlistData, identity: Identity, cfg: Config) -> Draft | None:
    review = lowest_review(olist.reviews_by_order.get(order.order_id, []))
    trigger = decide_trigger(order, review, cfg)
    if trigger is None:
        return None
    r = rng(cfg.seed, "ticket", order.order_id)
    created = decide_created_at(trigger, order, review, r)
    if created >= cfg.sim_end:
        return None  # hasn't happened yet in the simulated world

    if trigger == "baseline":
        topic = r.choice(BASELINE_TOPICS)
    elif trigger == "low_review":
        topic = r.choice(LOW_REVIEW_TOPICS)
    else:
        topic = "delivery_delay"
    severity = decide_severity(trigger, order, review)
    draft = Draft(order, trigger, topic, severity, created)

    person = identity.customers[order.customer_unique_id]
    order_ref = (
        order.order_id
        if uniform(cfg.seed, "ticket_order_ref", order.order_id) < (cfg.ticket_order_reference_rate)
        else None
    )
    agent = r.choice(AGENT_NAMES)
    if topic == "delivery_delay":
        delivered = order.delivered_local and local_to_utc(order.delivered_local)
        waiting = not (delivered and delivered <= created)
        days = (
            max(1, (created - local_to_utc(order.estimated_local)).days)
            if waiting
            else (order.days_late)
        )
    else:
        days = order.days_late
    slots = _slots(order, person, olist, order_ref, agent, days)
    comments, solved = build_comments(draft, slots, agent, r)

    # Cut everything at the end of the simulated world.
    end = cfg.sim_end
    closed = solved + timedelta(days=cfg.ticket_auto_close_days)
    visible = [c for c in comments if c[0] < end]
    if closed < end:
        status = "closed"
    elif solved < end:
        status = "solved"
    elif not any(c[1] == "agent" for c in visible):
        status = "new"
    else:
        status = "pending" if visible[-1][1] == "agent" else "open"
    updated = max([c[0] for c in visible] + ([closed] if closed < end else []))

    rating = None
    if status in ("solved", "closed") and r.random() < cfg.ticket_csat_response_rate:
        rating = "bad" if r.random() < P_BAD_RATING[trigger] else "good"
    priority = PRIORITY_BY_SEVERITY[severity]
    if severity == "angry" and (order.days_late >= 20 or topic == "refund_request"):
        priority = "urgent"

    email = person.email
    if uniform(cfg.seed, "ticket_email_noise", order.order_id) < cfg.ticket_email_noise_rate:
        email = noisy_email(email, rng(cfg.seed, "ticket_email_variant", order.order_id))
        draft.email_noise = True

    draft.comments = visible
    draft.body = {
        "subject": r.choice(T.SUBJECTS[topic]),
        "description": visible[0][3],
        "status": status,
        "priority": priority,
        "channel": weighted_choice(r, CHANNELS),
        "requester_name": f"{person.first_name} {person.last_name}",
        "requester_email": email,
        "order_reference": order_ref,
        "satisfaction_rating": rating,
        "created_at": iso_utc(created),
        "updated_at": iso_utc(updated),
        "solved_at": iso_utc(solved) if solved < end else None,
    }
    return draft


def build_tickets(olist: OlistData, identity: Identity, cfg: Config) -> list[Draft]:
    drafts = [d for o in olist.orders if (d := make_ticket(o, olist, identity, cfg))]
    drafts.sort(key=lambda d: (d.created_at, d.order.order_id))  # ticket_id follows creation
    return drafts


def run(olist: OlistData, paths: Paths, cfg: Config) -> dict[str, int]:
    drafts = build_tickets(olist, load_identity(paths), cfg)
    paths.helpdesk.mkdir(parents=True, exist_ok=True)
    comment_id = 0
    with open(paths.helpdesk / "tickets.jsonl", "w", encoding="utf-8", newline="\n") as fh:
        for ticket_id, d in enumerate(drafts, start=1):
            comments = []
            for ts, author_type, author_name, body in d.comments:
                comment_id += 1
                comments.append(
                    {
                        "comment_id": comment_id,
                        "author_type": author_type,
                        "author_name": author_name,
                        "body": body,
                        "created_at": iso_utc(ts),
                    }
                )
            ticket = {"ticket_id": ticket_id, **d.body, "comments": comments}
            fh.write(json.dumps(ticket, ensure_ascii=False, separators=(",", ":")) + "\n")
    labels = write_csv(
        paths.truth / "ticket_labels.csv",
        LABEL_HEADER,
        (
            (
                i,
                d.order.order_id,
                d.order.customer_unique_id,
                d.trigger,
                d.topic,
                d.severity,
                "true" if d.email_noise else "false",
            )
            for i, d in enumerate(drafts, start=1)
        ),
    )
    return {"tickets": len(drafts), "ticket_comments": comment_id, "ticket_labels": labels}


def main() -> None:
    paths = default_paths()
    print(f"tickets: {run(load_olist(paths.olist), paths, Config())}")


if __name__ == "__main__":
    main()
