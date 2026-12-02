"""Salesforce contacts file: the top customers by lifetime spend.

Writes data/generated/crm/salesforce_contacts.csv. Phase 2 upserts it into the Salesforce
Developer org (5 MB storage, ~2 KB per record, so ~1,000 contacts is ~2 MB).

The CRM identifies people by Email only. It deliberately doesn't carry customer_unique_id:
linking a Contact back to Olist must go through email, like it would in a real company.

Rules (parameters in Config):
- Spend = sum of payment_value over the customer's orders, excluding canceled/unavailable.
- Rank by spend descending; ties broken by customer_unique_id so the cut is deterministic.
- Tier by rank: 1-100 Platinum, 101-400 Gold, 401-1,000 Silver.
- Account manager by regional territory of the customer's most recent address.

Run:  uv run python -m generators.crm
"""

from __future__ import annotations

from collections import defaultdict
from decimal import Decimal

from generators.common import OlistData, load_olist, rng, write_csv
from generators.config import Config, Paths, default_paths
from generators.identity import Identity, load_identity

HEADER = (
    "FirstName",
    "LastName",
    "Email",
    "MailingCity",
    "MailingState",
    "Tier__c",
    "Account_Manager__c",
    "Customer_Since__c",
)

# Eight generated account managers, grouped by territory. São Paulo state has ~40% of
# customers, so it gets three reps.
TERRITORY_REPS: dict[str, tuple[str, ...]] = {
    "SP": ("Beatriz Lima", "Rafael Souza", "Camila Rocha"),
    "RJ/ES": ("Thiago Alves",),
    "MG": ("Juliana Costa",),
    "South": ("Marcelo Ribeiro",),
    "Northeast": ("Fernanda Dias",),
    "North/Center-West": ("Gustavo Nunes",),
}
_STATE_TERRITORY = {
    "SP": "SP",
    "RJ": "RJ/ES",
    "ES": "RJ/ES",
    "MG": "MG",
    **dict.fromkeys(("PR", "SC", "RS"), "South"),
    **dict.fromkeys(("BA", "PE", "CE", "MA", "PB", "RN", "AL", "SE", "PI"), "Northeast"),
    **dict.fromkeys(
        ("AM", "PA", "AC", "RO", "RR", "AP", "TO", "DF", "GO", "MT", "MS"), "North/Center-West"
    ),
}


def lifetime_spend(olist: OlistData, cfg: Config) -> dict[str, Decimal]:
    spend: dict[str, Decimal] = defaultdict(Decimal)
    for order in olist.orders:
        if order.status not in cfg.crm_excluded_order_statuses:
            spend[order.customer_unique_id] += olist.payment_total_by_order.get(
                order.order_id, Decimal(0)
            )
    return dict(spend)


def top_customers(olist: OlistData, cfg: Config) -> list[tuple[str, Decimal]]:
    """[(customer_unique_id, spend)] for the top N, best first."""
    ranked = sorted(
        ((uid, s) for uid, s in lifetime_spend(olist, cfg).items() if s > 0),
        key=lambda t: (-t[1], t[0]),
    )
    return ranked[: cfg.crm_contact_count]


def tier_for_rank(rank: int, cfg: Config) -> str:
    for tier, last_rank in cfg.crm_tiers:
        if rank <= last_rank:
            return tier
    raise ValueError(f"rank {rank} is beyond the last tier")


def build_contacts(olist: OlistData, identity: Identity, cfg: Config) -> list[tuple[str, ...]]:
    rows = []
    for rank, (uid, _spend) in enumerate(top_customers(olist, cfg), start=1):
        person = identity.customers[uid]
        orders = olist.orders_by_customer[uid]
        city, state, _zip = olist.address_by_customer_id[orders[-1].customer_id]  # latest
        reps = TERRITORY_REPS[_STATE_TERRITORY.get(state, "North/Center-West")]
        rows.append(
            (
                person.first_name,
                person.last_name,
                person.email,
                city.title(),  # typed by a human into a CRM, unlike Olist's lowercase
                state,
                tier_for_rank(rank, cfg),
                rng(cfg.seed, "account_manager", uid).choice(reps),
                orders[0].purchase_local.date().isoformat(),
            )
        )
    return rows


def run(olist: OlistData, paths: Paths, cfg: Config) -> dict[str, int]:
    contacts = build_contacts(olist, load_identity(paths), cfg)
    return {
        "salesforce_contacts": write_csv(paths.crm / "salesforce_contacts.csv", HEADER, contacts)
    }


def main() -> None:
    paths = default_paths()
    print(f"crm: {run(load_olist(paths.olist), paths, Config())}")


if __name__ == "__main__":
    main()
