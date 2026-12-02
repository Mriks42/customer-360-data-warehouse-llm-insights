"""Marketing exports and usage logs: local file checks and stage-only loading."""

from datetime import date
from pathlib import Path

import pytest

from generators.marketing import HEADERS
from ingestion import marketing, usage_logs
from ingestion.marketing import ExportContractError
from ingestion.snowflake_io import RawLoader, TableLoad
from ingestion.usage_logs import MissingPartitionError
from ingestion.windows import Window
from tests.ingestion.fakes import FakeConnection

W3 = Window(date(2017, 3, 28), date(2017, 3, 31))  # three days


def write_export(root: Path, table: str, day, lines: list[str], header=None) -> Path:
    path = marketing.daily_file(root, table, day)
    path.parent.mkdir(parents=True, exist_ok=True)
    head = ",".join(header or HEADERS[table])
    path.write_text("\n".join([head, *lines]) + "\n", encoding="utf-8")
    return path


AD = "2017-03-28,display,di_2017q1,100,3,5.10"


def test_extract_counts_rows_skips_header_only_days_and_keeps_the_layout(tmp_path):
    write_export(tmp_path, "ad_spend", date(2017, 3, 28), [AD, AD])
    write_export(tmp_path, "ad_spend", date(2017, 3, 29), [])  # no rows that day
    write_export(tmp_path, "ad_spend", date(2017, 3, 30), [AD])
    ex = marketing.extract(tmp_path, "ad_spend", W3)
    assert ex.rows == 3
    assert [u.stage_path for u in ex.uploads] == [
        "dt=2017-03-28/ad_spend_2017-03-28.csv",
        "dt=2017-03-30/ad_spend_2017-03-30.csv",
    ]
    assert ex.stage_root == "marketing/ad_spend"
    assert ex.csv_columns == tuple(HEADERS["ad_spend"])


def test_missing_daily_file_is_an_error_not_an_empty_day(tmp_path):
    write_export(tmp_path, "ad_spend", date(2017, 3, 28), [AD])
    with pytest.raises(ExportContractError, match="missing export for ad_spend on 2017-03-29"):
        marketing.extract(tmp_path, "ad_spend", W3)


def test_renamed_column_fails_before_upload(tmp_path):
    header = [*HEADERS["ad_spend"][:-1], "spend_usd"]
    write_export(tmp_path, "ad_spend", date(2017, 3, 28), [AD], header=header)
    with pytest.raises(ExportContractError, match="header"):
        marketing.extract(tmp_path, "ad_spend", Window(date(2017, 3, 28), date(2017, 3, 29)))


def test_row_with_wrong_field_count_fails(tmp_path):
    write_export(tmp_path, "ad_spend", date(2017, 3, 28), [AD, "2017-03-28,display,extra"])
    with pytest.raises(ExportContractError, match="line 3: 3 fields"):
        marketing.extract(tmp_path, "ad_spend", Window(date(2017, 3, 28), date(2017, 3, 29)))


def test_quoted_commas_and_empty_fields_are_one_field_each(tmp_path):
    rows = ['c1,"Black Friday, 2017",email,promo,2017-11-24,2017-11-25,']
    write_export(tmp_path, "campaigns", date(2017, 3, 28), rows)
    ex = marketing.extract(tmp_path, "campaigns", Window(date(2017, 3, 28), date(2017, 3, 29)))
    assert ex.rows == 1


# --------------------------------------------------------------------------------------
# Usage logs
# --------------------------------------------------------------------------------------


def make_partitions(root: Path, days, files_per_day=2) -> None:
    for d in days:
        folder = usage_logs.day_folder(root, d)
        folder.mkdir(parents=True)
        for i in range(files_per_day):
            (folder / f"part-2017-0{i + 3}.jsonl.gz").write_bytes(b"\x1f\x8b" + b"0" * 20)


def test_plan_uploads_mirrors_the_local_layout(tmp_path):
    make_partitions(tmp_path, W3.days())
    uploads, folders = usage_logs.plan_uploads(tmp_path, W3)
    assert folders == [
        "usage_logs/dt=2017-03-28",
        "usage_logs/dt=2017-03-29",
        "usage_logs/dt=2017-03-30",
    ]
    assert len(uploads) == 6
    assert uploads[0].stage_path == "dt=2017-03-28/part-2017-03.jsonl.gz"


def test_missing_partition_is_an_error(tmp_path):
    make_partitions(tmp_path, [date(2017, 3, 28)])
    with pytest.raises(MissingPartitionError, match="2017-03-29"):
        usage_logs.plan_uploads(tmp_path, W3)


def test_stage_replace_empties_each_folder_then_uploads(tmp_path):
    make_partitions(tmp_path, W3.days())
    uploads, folders = usage_logs.plan_uploads(tmp_path, W3)
    conn = FakeConnection()
    result = RawLoader(conn, upload_threads=1).replace_stage_files(
        TableLoad("usage_logs", usage_logs.TABLE_LABEL, W3), usage_logs.STAGE_ROOT, uploads, folders
    )
    verbs = conn.verbs()
    assert verbs[:2] == ["ALTER", "INSERT"]
    assert verbs.count("REMOVE") == 3 and verbs.count("PUT") == 6
    assert max(i for i, v in enumerate(verbs) if v == "REMOVE") < verbs.index("PUT")
    assert conn.sql("REMOVE")[0] == "REMOVE '@RAW.LANDING/usage_logs/dt=2017-03-28/'"
    assert "status = 'succeeded'" in conn.sql("UPDATE")[-1]
    assert (result.files, result.bytes) == (6, 6 * 22)
