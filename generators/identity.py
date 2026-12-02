"""Identity spine: the one place where people, emails and devices are created.

Runs first. Writes data/generated/identity/{customers,devices,prospects}.csv. Every other
generator and the Postgres loader *read these files*; none of them invent identifiers.
That's what makes keys line up across sources by construction, and it leaves a ground
truth to measure identity resolution against in Phase 4.

Run:  uv run python -m generators.identity
"""

from __future__ import annotations

import argparse
from collections import defaultdict
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

from generators.common import (
    OlistData,
    email_sha256,
    iso_utc,
    load_olist,
    read_csv,
    rng,
    stable_uuid,
    weighted_choice,
    write_csv,
)
from generators.config import Config, Paths, default_paths
from generators.names import FIRST_NAMES, LAST_NAMES, ascii_fold

# Local-part patterns and how often each is used.
EMAIL_FORMATS: tuple[tuple[str, float], ...] = (
    ("{first}.{last}", 0.35),
    ("{first}{last}", 0.15),
    ("{first}_{last}", 0.10),
    ("{f}{last}", 0.15),
    ("{first}.{last}{nn}", 0.15),
    ("{first}{yyyy}", 0.10),
)

CUSTOMER_HEADER = (
    "customer_unique_id",
    "first_name",
    "last_name",
    "email",
    "email_sha256",
    "first_purchase_local",  # Olist convention: São Paulo local time, no offset
    "marketing_opt_in",
    "opt_in_at_utc",
)
PROSPECT_HEADER = (
    "prospect_id",
    "first_name",
    "last_name",
    "email",
    "email_sha256",
    "opt_in_at_utc",
)
DEVICE_HEADER = ("device_id", "owner_type", "owner_id", "platform", "device_index")


@dataclass(frozen=True, slots=True)
class Person:
    person_id: str  # customer_unique_id, or prospect_id for prospects
    kind: str  # "customer" | "prospect"
    first_name: str
    last_name: str
    email: str  # canonical (lowercase, no whitespace)
    email_sha256: str
    opt_in_at: datetime | None  # UTC; None = never subscribed to marketing email
    first_purchase_local: datetime | None  # customers only


@dataclass(frozen=True, slots=True)
class Device:
    device_id: str
    owner_type: str  # "customer" | "prospect"
    owner_id: str
    platform: str
    device_index: int


@dataclass
class Identity:
    customers: dict[str, Person]
    prospects: dict[str, Person]
    devices_by_owner: dict[str, list[Device]]

    def person_by_hash(self) -> dict[str, Person]:
        out = {p.email_sha256: p for p in self.customers.values()}
        out.update({p.email_sha256: p for p in self.prospects.values()})
        return out

    def all_people(self) -> list[Person]:
        return list(self.customers.values()) + list(self.prospects.values())


# --------------------------------------------------------------------------------------
# Building
# --------------------------------------------------------------------------------------


def _draw_name(cfg: Config, key: str) -> tuple[str, str]:
    r = rng(cfg.seed, "name", key)
    return r.choice(FIRST_NAMES), r.choice(LAST_NAMES)


def _draw_email_parts(cfg: Config, key: str, first: str, last: str) -> tuple[str, str]:
    r = rng(cfg.seed, "email", key)
    pattern = weighted_choice(r, EMAIL_FORMATS)
    first_a, last_a = ascii_fold(first), ascii_fold(last)
    local = pattern.format(
        first=first_a,
        last=last_a,
        f=first_a[0],
        nn=r.randint(10, 99),
        yyyy=r.randint(1960, 2002),
    )
    return local, weighted_choice(r, cfg.email_domain_weights)


def _claim_email(local: str, domain: str, taken: set[str]) -> str:
    """Resolve collisions deterministically: people are processed in sorted id order, and
    a taken address gets the next free numeric suffix (joao.silva -> joao.silva2)."""
    email, n = f"{local}@{domain}", 2
    while email in taken:
        email, n = f"{local}{n}@{domain}", n + 1
    taken.add(email)
    return email


def _draw_devices(cfg: Config, owner_type: str, owner_id: str, count: int) -> list[Device]:
    r = rng(cfg.seed, "devices", owner_id)
    return [
        Device(
            device_id=stable_uuid(cfg.seed, "device", f"{owner_id}|{i}"),
            owner_type=owner_type,
            owner_id=owner_id,
            platform=weighted_choice(r, cfg.platform_weights),
            device_index=i,
        )
        for i in range(count)
    ]


def _draw_customer_opt_in(cfg: Config, uid: str, first_purchase_utc: datetime) -> datetime | None:
    r = rng(cfg.seed, "opt_in", uid)
    if r.random() >= cfg.marketing_opt_in_rate:
        return None
    if r.random() < cfg.opt_in_before_first_purchase_share:
        days_before = r.uniform(1, cfg.opt_in_max_days_before_first_purchase)
        opt_in = max(first_purchase_utc - timedelta(days=days_before), cfg.sim_start)
    else:
        opt_in = first_purchase_utc  # ticked the newsletter box at checkout
    return opt_in.replace(microsecond=0)


def build_identity(olist: OlistData, cfg: Config) -> Identity:
    """Build the spine for *all* customers in the Olist data (never a sample), so a
    dev-scale run elsewhere can't change anyone's email."""
    taken: set[str] = set()
    customers: dict[str, Person] = {}
    devices: dict[str, list[Device]] = {}

    for uid in olist.customer_unique_ids:  # sorted: makes collision handling deterministic
        first, last = _draw_name(cfg, uid)
        email = _claim_email(*_draw_email_parts(cfg, uid, first, last), taken)
        first_order = olist.orders_by_customer[uid][0]
        customers[uid] = Person(
            person_id=uid,
            kind="customer",
            first_name=first,
            last_name=last,
            email=email,
            email_sha256=email_sha256(email),
            opt_in_at=_draw_customer_opt_in(cfg, uid, first_order.purchase_utc),
            first_purchase_local=first_order.purchase_local,
        )
        count_draw = rng(cfg.seed, "device_count", uid)
        n_devices = count_draw.choices(
            range(1, len(cfg.devices_per_customer_weights) + 1),
            weights=cfg.devices_per_customer_weights,
        )[0]
        devices[uid] = _draw_devices(cfg, "customer", uid, n_devices)

    prospects: dict[str, Person] = {}
    span = (cfg.sim_end - timedelta(days=1) - cfg.sim_start).total_seconds()
    for i in range(1, round(cfg.prospect_ratio * len(customers)) + 1):
        pid = f"prospect_{i:06d}"
        first, last = _draw_name(cfg, pid)
        email = _claim_email(*_draw_email_parts(cfg, pid, first, last), taken)
        opt_in = cfg.sim_start + timedelta(
            seconds=int(rng(cfg.seed, "opt_in", pid).uniform(0, span))
        )
        prospects[pid] = Person(
            pid, "prospect", first, last, email, email_sha256(email), opt_in, None
        )
        devices[pid] = _draw_devices(cfg, "prospect", pid, 1)

    return Identity(customers=customers, prospects=prospects, devices_by_owner=devices)


# --------------------------------------------------------------------------------------
# Writing and reading
# --------------------------------------------------------------------------------------


def write_identity(identity: Identity, paths: Paths) -> dict[str, int]:
    out = paths.identity
    n_customers = write_csv(
        out / "customers.csv",
        CUSTOMER_HEADER,
        (
            (
                p.person_id,
                p.first_name,
                p.last_name,
                p.email,
                p.email_sha256,
                p.first_purchase_local.strftime("%Y-%m-%d %H:%M:%S")
                if p.first_purchase_local
                else "",
                "true" if p.opt_in_at else "false",
                iso_utc(p.opt_in_at) if p.opt_in_at else "",
            )
            for p in identity.customers.values()
        ),
    )
    n_prospects = write_csv(
        out / "prospects.csv",
        PROSPECT_HEADER,
        (
            (p.person_id, p.first_name, p.last_name, p.email, p.email_sha256, iso_utc(p.opt_in_at))
            for p in identity.prospects.values()
            if p.opt_in_at
        ),
    )
    n_devices = write_csv(
        out / "devices.csv",
        DEVICE_HEADER,
        (
            (d.device_id, d.owner_type, d.owner_id, d.platform, d.device_index)
            for owner in identity.devices_by_owner.values()
            for d in owner
        ),
    )
    return {"customers": n_customers, "prospects": n_prospects, "devices": n_devices}


def _parse_utc(value: str) -> datetime | None:
    return datetime.strptime(value, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=UTC) if value else None


def load_identity(paths: Paths) -> Identity:
    customers = {
        row["customer_unique_id"]: Person(
            person_id=row["customer_unique_id"],
            kind="customer",
            first_name=row["first_name"],
            last_name=row["last_name"],
            email=row["email"],
            email_sha256=row["email_sha256"],
            opt_in_at=_parse_utc(row["opt_in_at_utc"]),
            first_purchase_local=datetime.strptime(
                row["first_purchase_local"], "%Y-%m-%d %H:%M:%S"
            ),
        )
        for row in read_csv(paths.identity / "customers.csv")
    }
    prospects = {
        row["prospect_id"]: Person(
            person_id=row["prospect_id"],
            kind="prospect",
            first_name=row["first_name"],
            last_name=row["last_name"],
            email=row["email"],
            email_sha256=row["email_sha256"],
            opt_in_at=_parse_utc(row["opt_in_at_utc"]),
            first_purchase_local=None,
        )
        for row in read_csv(paths.identity / "prospects.csv")
    }
    devices: dict[str, list[Device]] = defaultdict(list)
    for row in read_csv(paths.identity / "devices.csv"):
        devices[row["owner_id"]].append(
            Device(
                row["device_id"],
                row["owner_type"],
                row["owner_id"],
                row["platform"],
                int(row["device_index"]),
            )
        )
    return Identity(customers=customers, prospects=prospects, devices_by_owner=dict(devices))


def run(olist: OlistData, paths: Paths, cfg: Config) -> dict[str, int]:
    return write_identity(build_identity(olist, cfg), paths)


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.parse_args(argv)
    paths, cfg = default_paths(), Config()
    counts = run(load_olist(paths.olist), paths, cfg)
    print(f"identity: {counts}")


if __name__ == "__main__":
    main()
