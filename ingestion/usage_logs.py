"""Raw usage logs -> Snowflake stage only. No table.

Twenty million clickstream events are the one source big enough for Spark (Phase 3), and
CLAUDE.md keeps raw events out of warehouse tables: only Spark's sessions and daily
aggregates become tables. Phase 2 lands the raw files in the stage, mirroring the local
layout (usage_logs/dt=YYYY-MM-DD/part-YYYY-MM.jsonl.gz), so the landing zone holds the
complete raw history and can still be queried ad hoc without loading, e.g.
    SELECT $1:event_type, COUNT(*) FROM @RAW.LANDING/usage_logs/dt=2017-11-24/
        (FILE_FORMAT => 'RAW.FF_JSON') GROUP BY 1;

Idempotency uses the same idea as tables: for every day in the window, the stage folder is
emptied and then re-uploaded, so stale files from an older generator run can't linger.
"""

from __future__ import annotations

from pathlib import Path

from ingestion.snowflake_io import Upload
from ingestion.windows import Window

SOURCE = "usage_logs"
STAGE_ROOT = "usage_logs"
TABLE_LABEL = "LANDING/usage_logs"  # what LOAD_LOG.table_name shows for these loads


class MissingPartitionError(RuntimeError):
    pass


def day_folder(usage_dir: Path, day) -> Path:
    return usage_dir / f"dt={day}"


def plan_uploads(usage_dir: Path, window: Window) -> tuple[list[Upload], list[str]]:
    """Files to upload and stage folders to empty first, for every day in the window."""
    uploads, folders = [], []
    for day in window.days():
        folder = day_folder(usage_dir, day)
        if not folder.is_dir():
            raise MissingPartitionError(f"no usage-log partition for {day}: {folder}")
        folders.append(f"{STAGE_ROOT}/dt={day}")
        uploads += [Upload(f, f"dt={day}/{f.name}") for f in sorted(folder.glob("*.jsonl.gz"))]
    return uploads, folders
