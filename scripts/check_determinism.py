"""Determinism check: generate everything twice and compare every file's sha256.

Run A renders usage logs with 1 worker, run B with all CPUs. Identical manifests prove the
output depends only on the seed and config, not on the run or on parallelism. Uses a dev
scale (2% of customers, 500k events) so it finishes in about a minute.

Run:  uv run python -m scripts.check_determinism
"""

from __future__ import annotations

import dataclasses
import json
import sys
import tempfile
from pathlib import Path

from generators.config import Config, Paths, default_paths
from generators.pipeline import generate_all

DEV_SCALE = {"usage_target_events": 500_000, "usage_customer_sample_pct": 2.0}


def main() -> int:
    cfg = dataclasses.replace(Config(), **DEV_SCALE)
    olist = default_paths().olist
    manifests = []
    with tempfile.TemporaryDirectory(prefix="c360-determinism-") as tmp:
        for name, workers in (("A", 1), ("B", 0)):
            print(f"Run {name} (usage-log workers: {'1' if workers == 1 else 'all CPUs'})")
            paths = Paths(olist=olist, data=Path(tmp) / name)
            generate_all(paths, cfg, workers, log=lambda m: print(f"  {m}"))
            manifests.append(json.loads(paths.manifest.read_text()))
    a, b = manifests
    differing = sorted(
        k for k in a["files"].keys() | b["files"].keys() if a["files"].get(k) != b["files"].get(k)
    )
    if differing or a != b:
        print(f"\nFAIL: {len(differing)} files differ, e.g. {differing[:5]}")
        return 1
    print(
        f"\nPASS: {len(a['files']):,} files, {a['totals']['bytes'] / 1e6:,.0f} MB, identical sha256"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
