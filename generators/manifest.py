"""manifest.json: what a generation run produced, with a sha256 per file.

Two runs with the same seed and config must produce identical manifests; that's the
determinism check (scripts/check_determinism.py). The manifest deliberately contains no
timestamps or machine details, so it is itself reproducible.
"""

from __future__ import annotations

import dataclasses
import hashlib
import json
from datetime import datetime
from pathlib import Path

from generators.config import Config, Paths


def _sha256(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        while chunk := fh.read(1 << 20):
            h.update(chunk)
    return h.hexdigest()


def _text_rows(path: Path) -> int:
    """Data rows in a generated text file (none of them contain embedded newlines)."""
    with open(path, "rb") as fh:
        lines = sum(chunk.count(b"\n") for chunk in iter(lambda: fh.read(1 << 20), b""))
    return lines - 1 if path.suffix == ".csv" else lines


def config_as_dict(cfg: Config) -> dict:
    return {
        k: v.isoformat() if isinstance(v, datetime) else v
        for k, v in dataclasses.asdict(cfg).items()
    }


def build_manifest(paths: Paths, cfg: Config, counts: dict[str, int]) -> dict:
    files = {}
    for root in (paths.generated, paths.landing):
        for path in sorted(p for p in root.rglob("*") if p.is_file() and p != paths.manifest):
            entry: dict = {"sha256": _sha256(path), "bytes": path.stat().st_size}
            if path.suffix in (".csv", ".jsonl"):
                entry["rows"] = _text_rows(path)
            files[path.relative_to(paths.data).as_posix()] = entry
    return {
        "seed": cfg.seed,
        "config": config_as_dict(cfg),
        "generator_counts": counts,
        "totals": {"files": len(files), "bytes": sum(f["bytes"] for f in files.values())},
        "files": files,
    }


def write_manifest(paths: Paths, cfg: Config, counts: dict[str, int]) -> dict:
    manifest = build_manifest(paths, cfg, counts)
    paths.manifest.parent.mkdir(parents=True, exist_ok=True)
    paths.manifest.write_text(json.dumps(manifest, indent=1, sort_keys=True) + "\n")
    return manifest
