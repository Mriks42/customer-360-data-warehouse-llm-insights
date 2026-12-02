"""Every generation parameter in one place.

The README's "generation rules" section points here. If a number shapes the synthetic
data (a rate, a probability, a window), it lives in `Config`, not inline in a generator.
Changing a value here and regenerating is the only way generated data should change.
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]


@dataclass(frozen=True)
class Config:
    # Fixed seed. Every random draw in every generator is derived from it (see common.rng).
    seed: int = 20240501

    # The simulated world covers [sim_start, sim_end). Olist purchases run
    # 2016-09-04 .. 2018-10-17; the window adds slack for tickets and late events.
    sim_start: datetime = datetime(2016, 9, 1, tzinfo=UTC)
    sim_end: datetime = datetime(2018, 11, 1, tzinfo=UTC)

    # --- Identity spine -------------------------------------------------------------
    devices_per_customer_weights: tuple[float, ...] = (0.6, 0.3, 0.1)  # P(1), P(2), P(3)
    platform_weights: tuple[tuple[str, float], ...] = (
        ("web", 0.50),
        ("android", 0.35),
        ("ios", 0.15),
    )
    # RFC 2606 reserved domains: a generated address can never belong to a real person.
    email_domain_weights: tuple[tuple[str, float], ...] = (
        ("example.com", 0.5),
        ("example.org", 0.3),
        ("example.net", 0.2),
    )
    marketing_opt_in_rate: float = 0.6
    # Of opted-in customers, this share signed up to the newsletter before buying
    # (between 1 and opt_in_max_days_before_first_purchase days earlier).
    opt_in_before_first_purchase_share: float = 0.35
    opt_in_max_days_before_first_purchase: int = 60
    # Marketing-only people who never buy, as a share of the customer count.
    prospect_ratio: float = 0.2

    # --- CRM (Salesforce contacts file) --------------------------------------------
    crm_contact_count: int = 1000
    # (tier, last rank in tier): ranks 1-100 Platinum, 101-400 Gold, 401-1000 Silver.
    crm_tiers: tuple[tuple[str, int], ...] = (("Platinum", 100), ("Gold", 400), ("Silver", 1000))
    crm_excluded_order_statuses: tuple[str, ...] = ("canceled", "unavailable")

    # --- Support tickets ------------------------------------------------------------
    ticket_baseline_rate: float = 0.02  # share of non-trigger orders that still get a ticket
    ticket_email_noise_rate: float = 0.05  # requester email in mixed case / with whitespace
    ticket_order_reference_rate: float = 0.6  # ticket carries the order id
    ticket_csat_response_rate: float = 0.3  # solved tickets that get a satisfaction rating
    ticket_auto_close_days: int = 4  # solved -> closed

    # --- Marketing ------------------------------------------------------------------
    email_audience_share_range: tuple[float, float] = (0.10, 0.20)
    email_open_rate_mean: float = 0.20
    email_click_given_open: float = 0.12
    email_unsubscribe_rate: float = 0.002
    # Share of eligible orders (customer subscribed before purchase) that get a
    # click on an email sent 0-7 days before the purchase.
    email_forced_click_order_share: float = 0.15
    attribution_window_days: int = 7
    ad_spend_share_of_revenue: float = 0.10
    ad_channel_shares: tuple[tuple[str, float], ...] = (
        ("paid_search", 0.50),
        ("paid_social", 0.33),
        ("display", 0.17),
    )

    # --- Usage logs -----------------------------------------------------------------
    usage_target_events: int = 20_000_000  # approximate; anonymous traffic fills the gap
    usage_customer_sample_pct: float = 100.0  # < 100 for fast dev runs
    pre_purchase_sessions_mean: float = 2.0  # Poisson mean, before the checkout session
    pre_purchase_window_days: int = 14
    pre_purchase_login_rate: float = 0.3
    browse_sessions_per_day: float = 0.05  # Poisson rate over the customer's active window
    browse_window_days_before_first: int = 30
    browse_window_days_after_last: int = 90
    browse_login_rate: float = 0.2
    paid_traffic_share: float = 0.2  # sessions that arrive from a paid ad (utm tags)
    long_gap_rate: float = 0.01  # within-session gaps of 20-40 min (sessionization edge case)
    anon_extra_sessions_mean: float = 1.5  # anonymous visitor: 1 + Poisson(mean) sessions
    anon_revisit_window_days: int = 30


@dataclass(frozen=True)
class Paths:
    """Where inputs are read from and outputs are written to.

    `data` is the root for generated/ and landing/. Tests and the determinism check
    point it at a temporary folder; normal runs use <repo>/data.
    """

    olist: Path
    data: Path

    @property
    def generated(self) -> Path:
        return self.data / "generated"

    @property
    def identity(self) -> Path:
        return self.generated / "identity"

    @property
    def crm(self) -> Path:
        return self.generated / "crm"

    @property
    def helpdesk(self) -> Path:
        return self.generated / "helpdesk"

    @property
    def truth(self) -> Path:
        return self.generated / "truth"

    @property
    def manifest(self) -> Path:
        return self.generated / "manifest.json"

    @property
    def landing(self) -> Path:
        """Mirrors the Snowflake stage layout; Phase 2 uploads this folder as-is."""
        return self.data / "landing"

    @property
    def usage_logs(self) -> Path:
        return self.landing / "usage_logs"

    @property
    def marketing(self) -> Path:
        return self.landing / "marketing"


def default_paths() -> Paths:
    data = Path(os.environ.get("C360_DATA_DIR", REPO_ROOT / "data"))
    olist = Path(os.environ.get("C360_OLIST_DIR", data / "olist"))
    return Paths(olist=olist, data=data)
