"""Run every generator in dependency order, then write the manifest.

  identity  ->  crm, tickets, marketing  ->  usage_logs (needs marketing's email clicks)

Run:  uv run python -m generators.pipeline [--target-events N] [--customer-sample-pct P]
"""

from __future__ import annotations

import argparse
import dataclasses
import time
from collections.abc import Callable

from generators import crm, identity, marketing, tickets, usage_logs
from generators.common import load_olist
from generators.config import Config, Paths, default_paths
from generators.manifest import write_manifest


def generate_all(
    paths: Paths, cfg: Config, workers: int = 0, log: Callable[[str], None] = print
) -> dict[str, int]:
    started = time.perf_counter()
    olist = load_olist(paths.olist)
    log(f"{'olist':<11}{time.perf_counter() - started:6.1f}s  loaded {len(olist.orders):,} orders")
    counts: dict[str, int] = {}
    steps: list[tuple[str, Callable[[], dict[str, int]]]] = [
        ("identity", lambda: identity.run(olist, paths, cfg)),
        ("crm", lambda: crm.run(olist, paths, cfg)),
        ("tickets", lambda: tickets.run(olist, paths, cfg)),
        ("marketing", lambda: marketing.run(olist, paths, cfg)),
        ("usage_logs", lambda: usage_logs.run(olist, paths, cfg, workers)),
    ]
    for name, step in steps:
        t0 = time.perf_counter()
        result = step()
        counts.update(result)
        summary = ", ".join(f"{k}={v:,}" for k, v in result.items())
        log(f"{name:<11}{time.perf_counter() - t0:6.1f}s  {summary}")
    t0 = time.perf_counter()
    manifest = write_manifest(paths, cfg, counts)
    log(
        f"{'manifest':<11}{time.perf_counter() - t0:6.1f}s  {manifest['totals']['files']:,} files, "
        f"{manifest['totals']['bytes'] / 1e6:,.0f} MB"
    )
    return counts


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Generate every synthetic source")
    parser.add_argument("--target-events", type=int, default=Config.usage_target_events)
    parser.add_argument(
        "--customer-sample-pct", type=float, default=Config.usage_customer_sample_pct
    )
    parser.add_argument("--workers", type=int, default=0, help="usage-log workers; 0 = CPUs - 1")
    args = parser.parse_args(argv)
    cfg = dataclasses.replace(
        Config(),
        usage_target_events=args.target_events,
        usage_customer_sample_pct=args.customer_sample_pct,
    )
    generate_all(default_paths(), cfg, args.workers)


if __name__ == "__main__":
    main()
