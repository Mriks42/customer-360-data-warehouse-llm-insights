"""Phase 4: score identity resolution against the generator's ground truth.

The identity spine (Phase 1) records who every generated record really belongs to:
identity/customers.csv and prospects.csv (each person's email and hash) and
truth/ticket_labels.csv (each ticket's real customer). None of it is in the warehouse: a
real pipeline has no answer key, so it's only used here, from outside, to measure the dbt
output (int_customer_identity and the facts built on it).

For each source:
  precision = correct matches / matches made        (did we ever link the wrong person?)
  recall    = correct matches / identifiers that belong to a customer  (did we miss any?)
Identifiers that belong to no customer (marketing prospects, unknown emails) must stay
unmatched.

Reads the local DuckDB build (make duckdb-raw dbt-build-duckdb); `make check-dbt-parity`
then shows Snowflake holds the same rows.

Run:  uv run python -m scripts.check_identity
"""

from __future__ import annotations

import sys
from dataclasses import dataclass, field

import duckdb

from generators.config import default_paths
from ingestion.duckdb_io import default_path


@dataclass
class Report:
    rows: list[tuple[bool, str, str]] = field(default_factory=list)

    def check(self, name: str, ok: bool, detail: str) -> None:
        self.rows.append((ok, name, detail))
        print(f"  {'PASS' if ok else 'FAIL'}  {name:<48} {detail}", flush=True)

    @staticmethod
    def info(name: str, detail: str) -> None:
        print(f"  INFO  {name:<48} {detail}", flush=True)

    @property
    def ok(self) -> bool:
        return all(ok for ok, _, _ in self.rows)


def n(x: int) -> str:
    return f"{x:,}"


def pct(part: int, whole: int) -> str:
    return f"{100 * part / whole:.2f}%" if whole else "n/a"


def connect() -> duckdb.DuckDBPyConnection:
    """In-memory session with the warehouse attached read-only and the truth files as views."""
    paths = default_paths()
    conn = duckdb.connect()
    conn.execute(f"ATTACH '{default_path()}' AS wh (READ_ONLY)")
    truth = {
        "truth_customers": paths.identity / "customers.csv",
        "truth_prospects": paths.identity / "prospects.csv",
        "truth_tickets": paths.truth / "ticket_labels.csv",
    }
    for view, path in truth.items():
        if not path.exists():
            raise SystemExit(f"missing ground truth {path}: run `make generate` first")
        conn.execute(f"CREATE VIEW {view} AS SELECT * FROM read_csv('{path}', all_varchar = true)")
    return conn


def one(conn: duckdb.DuckDBPyConnection, sql: str) -> tuple:
    return conn.execute(sql).fetchone()


def score(report: Report, label: str, total: int, belongs: int, matched: int, correct: int):
    wrong = matched - correct
    missed = belongs - correct
    report.info(
        f"{label}: identifiers",
        f"{n(total)} ({n(belongs)} belong to a customer, {n(total - belongs)} don't)",
    )
    report.check(
        f"{label}: precision (no wrong person)",
        wrong == 0,
        f"{pct(correct, matched)} ({n(correct)} of {n(matched)} matches correct)",
    )
    report.check(
        f"{label}: recall (no customer missed)",
        missed == 0,
        f"{pct(correct, belongs)} ({n(correct)} of {n(belongs)})",
    )


def check_spine(report: Report, conn: duckdb.DuckDBPyConnection) -> None:
    truth, dim, same_hash = one(
        conn,
        """
        select
            (select count(*) from truth_customers),
            (select count(*) from wh.marts.dim_customers),
            (select count(*) from wh.marts.dim_customers d
             join truth_customers t on t.customer_unique_id = d.customer_unique_id
             where d.email_sha256 = t.email_sha256 and d.email = t.email)
        """,
    )
    report.check(
        "spine: one dim_customers row per true person",
        truth == dim,
        f"{n(dim)} rows, {n(truth)} people in the spine",
    )
    report.check(
        "spine: dbt's sha256 equals the generator's",
        same_hash == truth,
        f"{n(same_hash)} of {n(truth)} emails and hashes identical",
    )


def check_helpdesk(report: Report, conn: duckdb.DuckDBPyConnection) -> None:
    total, matched, correct, noisy, noisy_correct = one(
        conn,
        """
        select
            count(*),
            count(f.customer_unique_id),
            sum(case when f.customer_unique_id = t.customer_unique_id then 1 else 0 end),
            sum(case when t.email_noise = 'true' then 1 else 0 end),
            sum(case when t.email_noise = 'true'
                     and f.customer_unique_id = t.customer_unique_id then 1 else 0 end)
        from wh.marts.fct_tickets f
        join truth_tickets t on cast(t.ticket_id as bigint) = f.ticket_id
        """,
    )
    score(report, "helpdesk tickets", total, total, matched, correct)
    report.check(
        "helpdesk: noisy emails matched after normalizing",
        noisy_correct == noisy,
        f"{n(noisy_correct)} of {n(noisy)} tickets ({pct(noisy, total)} of all) with "
        "case/space noise",
    )
    by_method = conn.execute(
        "select customer_match_method, count(*) from wh.marts.fct_tickets group by 1 order by 1"
    ).fetchall()
    report.info("helpdesk: tickets by match method", ", ".join(f"{m} {n(c)}" for m, c in by_method))


def check_salesforce(report: Report, conn: duckdb.DuckDBPyConnection) -> None:
    total, belongs, matched, correct = one(
        conn,
        """
        select
            count(*),
            count(t.customer_unique_id),
            count(i.customer_unique_id),
            sum(case when i.customer_unique_id = t.customer_unique_id then 1 else 0 end)
        from wh.staging.stg_salesforce__contacts c
        join wh.intermediate.int_customer_identity i
            on i.source_system = 'salesforce' and i.source_identifier = c.contact_id
        left join truth_customers t on t.email = c.email
        """,
    )
    score(report, "salesforce contacts", total, belongs, matched, correct)


def check_hashes(report: Report, conn: duckdb.DuckDBPyConnection, source: str) -> None:
    total, belongs, matched, correct, prospects, prospects_unmatched = one(
        conn,
        f"""
        select
            count(*),
            count(t.customer_unique_id),
            count(i.customer_unique_id),
            sum(case when i.customer_unique_id = t.customer_unique_id then 1 else 0 end),
            count(p.prospect_id),
            sum(case when p.prospect_id is not null and not i.is_matched then 1 else 0 end)
        from wh.intermediate.int_customer_identity i
        left join truth_customers t on t.email_sha256 = i.source_identifier
        left join truth_prospects p on p.email_sha256 = i.source_identifier
        where i.source_system = '{source}'
        """,
    )
    score(report, f"{source} user_hash", total, belongs, matched, correct)
    if prospects:
        report.check(
            f"{source}: prospects stay unmatched",
            prospects_unmatched == prospects,
            f"{n(prospects_unmatched)} of {n(prospects)} prospect hashes unmatched",
        )
    nobody = total - belongs - prospects
    report.check(
        f"{source}: every hash is a known person",
        nobody == 0,
        f"{n(nobody)} hashes belong to neither a customer nor a prospect",
    )


def main() -> int:
    report = Report()
    conn = connect()
    print(f"Identity resolution vs ground truth ({default_path()})")
    check_spine(report, conn)
    check_helpdesk(report, conn)
    check_salesforce(report, conn)
    check_hashes(report, conn, "usage")
    check_hashes(report, conn, "marketing")
    passed = sum(ok for ok, _, _ in report.rows)
    print(f"\n{passed}/{len(report.rows)} checks passed")
    return 0 if report.ok else 1


if __name__ == "__main__":
    sys.exit(main())
