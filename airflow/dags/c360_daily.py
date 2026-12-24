"""Customer 360 daily pipeline: ingest every source, sessionize usage logs, build dbt.

One definition, two DAGs (`build_dag`), like a dev and a prod deployment of the same code:

    c360_daily        Snowflake: RAW tables + the stage, dbt as SVC_C360_DBT. Paused at creation.
    c360_daily_local  DuckDB: the same extractors and dbt models on data/duckdb/, for free.

They have separate run histories, so a day backfilled locally never counts as done in
Snowflake.

**One run = one business day D.** The schedule is midnight in São Paulo (the business's
clock, also used by dim_date and Phase 3's session day rule), with data intervals:
the run for D covers [D 00:00, D+1 00:00) São Paulo time and starts when it ends. Every
task gets D and D+1 and reads them in its source's own clock, as the CLIs already do:
Postgres and Spark in São Paulo days, the helpdesk, marketing, FX and raw usage logs in
UTC days. The interval is explicit (CronDataIntervalTimetable) because Airflow 3's default
cron timetable no longer creates data intervals.

**The data is historical** (2016-09 to 2018-10), so `end_date` is the last simulated day
and the scheduler never starts a run on its own: runs come from backfills
(`make airflow-backfill`) or manual triggers. Every task is idempotent (window replace,
full reloads, full dbt rebuild), so re-running any day gives the same tables.

    ingest_postgres ──┐
    ingest_helpdesk ──┤
    ingest_marketing ─┤
    ingest_fx ────────┼──► dbt (Cosmos: freshness, models + their tests, snapshot)
    ingest_salesforce ┤
    ingest_usage_logs ┤    (Snowflake only: raw files to the stage)
    wait_for_usage_partitions ► spark_usage ► load_usage_features ┘

Tasks run the project's CLIs with the project venv (/opt/c360-venv, built from uv.lock), and
Cosmos runs dbt from the same venv. Airflow's own environment never imports the pipeline.
"""

from __future__ import annotations

import os
from datetime import datetime, timedelta
from pathlib import Path

import pendulum
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.sensors.bash import BashSensor
from airflow.sdk import DAG
from airflow.timetables.interval import CronDataIntervalTimetable
from cosmos import DbtTaskGroup, ExecutionConfig, ProfileConfig, ProjectConfig, RenderConfig
from cosmos.constants import (
    ExecutionMode,
    InvocationMode,
    LoadMode,
    SourceRenderingBehavior,
    TestBehavior,
)

BUSINESS_TZ = "America/Sao_Paulo"
FIRST_DAY = pendulum.datetime(2016, 9, 1, tz=BUSINESS_TZ)
LAST_DAY = pendulum.datetime(2018, 10, 31, tz=BUSINESS_TZ)  # last simulated day

PROJECT = Path(os.environ.get("C360_PROJECT_DIR", "/opt/c360"))
VENV = Path(os.environ.get("C360_VENV", "/opt/c360-venv"))
PYTHON = VENV / "bin" / "python"
DBT = VENV / "bin" / "dbt"
# Spark runs in local mode inside the scheduler container; 3 GB is enough for one day of
# sessions plus the daily-feature rebuild, and fits Docker Desktop's 8 GB VM.
SPARK_DRIVER_MEMORY = os.environ.get("C360_SPARK_DRIVER_MEMORY", "3g")

DUCKDB_POOL = "duckdb"  # 1 slot, created by airflow-init: DuckDB allows one writing process
SLACK_CONN_ID = "slack_alerts"  # AIRFLOW_CONN_SLACK_ALERTS, built from SLACK_WEBHOOK_URL

TARGETS = {
    "snowflake": {"dag_id": "c360_daily", "pool": None},
    "duckdb": {"dag_id": "c360_daily_local", "pool": DUCKDB_POOL},
}

# One run's window: business day D and D+1, as YYYY-MM-DD (see business_day). Every CLI
# reads [start, end) in its source's own clock.
DAY = "{{ business_day(data_interval_start) }}"
NEXT_DAY = "{{ business_day(data_interval_end) }}"
WINDOW = ("--start", DAY, "--end", NEXT_DAY)


def business_day(instant: datetime) -> str:
    """The São Paulo calendar date of an instant, as YYYY-MM-DD.

    A run's data interval starts at São Paulo midnight. On the days Brazil's daylight
    saving began (2016-10-16, 2017-10-15, 2018-11-04) midnight didn't exist: clocks jumped
    to 01:00, and the interval starts then. Either way the local date is the business day.
    """
    return pendulum.instance(instant).in_timezone(BUSINESS_TZ).date().isoformat()


def cli(module: str, *args: str) -> str:
    """A shell command that runs one of the project's CLIs with the project venv."""
    return f"cd {PROJECT} && exec {PYTHON} -m {module} {' '.join(args)}"


def ingest_command(source: str, target: str) -> str:
    return cli(
        "ingestion.cli", "load", "--target", target, "--source", source, *WINDOW, "--chunk", "day"
    )


ALERT_TEXT = (
    ":red_circle: *{{ dag.dag_id }}* task `{{ ti.task_id }}` failed "
    "for business day {{ business_day(data_interval_start) }} "
    "(try {{ ti.try_number }}).\n<{{ ti.log_url }}|Open the log>"
)


def failure_callbacks() -> list:
    """Slack alert after a task's last retry fails, if a webhook is configured.

    Task-level, so the message names the task and links its log. Retries absorb transient
    errors (a dropped connection), so only failures that need a person reach Slack.
    """
    if not os.environ.get("SLACK_WEBHOOK_URL"):
        return []
    from airflow.providers.slack.notifications.slack_webhook import SlackWebhookNotifier

    return [SlackWebhookNotifier(slack_webhook_conn_id=SLACK_CONN_ID, text=ALERT_TEXT)]


def build_dag(target: str) -> DAG:
    cfg = TARGETS[target]
    pool = cfg["pool"]
    # Every task that writes to the warehouse: on DuckDB they take turns (pool of 1).
    writes = {"pool": pool} if pool else {}

    with DAG(
        dag_id=cfg["dag_id"],
        description=f"Customer 360 daily pipeline ({target})",
        doc_md=__doc__,
        schedule=CronDataIntervalTimetable("0 0 * * *", timezone=BUSINESS_TZ),
        start_date=FIRST_DAY,
        end_date=LAST_DAY,
        catchup=False,
        # One day at a time: the usage daily table and the marts are rebuilt in full from
        # everything loaded so far, and DuckDB has a single writer.
        max_active_runs=1,
        is_paused_upon_creation=True,
        user_defined_macros={"business_day": business_day},
        default_args={
            "owner": "c360",
            "retries": 2,
            "retry_delay": timedelta(minutes=5),
            # No task may run forever: a stuck query would keep the warehouse running.
            "execution_timeout": timedelta(minutes=30),
            "on_failure_callback": failure_callbacks(),
        },
        tags=["c360", target],
    ) as dag:
        sources = ["postgres", "helpdesk", "marketing", "fx", "salesforce"]
        if target == "snowflake":
            sources.append("usage_logs")  # raw files go to the stage; DuckDB has no stage
        ingests = [
            BashOperator(
                task_id=f"ingest_{source}",
                bash_command=ingest_command(source, target),
                **writes,
            )
            for source in sources
        ]

        # Sessions for São Paulo day D need UTC partitions D and D+1 (sessions run past
        # local midnight, and raw files are split by UTC day). In this simulation the files
        # already exist; in production this is where the run waits for late data, in
        # reschedule mode so it doesn't hold a worker slot while waiting.
        wait = BashSensor(
            task_id="wait_for_usage_partitions",
            bash_command=cli("spark.read_plan", *WINDOW),
            # Exit 3 = "not delivered yet": check again later. Any other failure (a crash,
            # bad arguments) fails the task at once instead of polling for a day.
            retry_exit_code=3,
            mode="reschedule",
            poke_interval=timedelta(minutes=15),
            timeout=timedelta(hours=24),
        )
        spark = BashOperator(
            task_id="spark_usage",
            bash_command=cli(
                "spark.job", *WINDOW, "--chunk", "day", "--driver-memory", SPARK_DRIVER_MEMORY
            ),
        )
        load_usage = BashOperator(
            task_id="load_usage_features",
            bash_command=ingest_command("usage_features", target),
            **writes,
        )
        wait >> spark >> load_usage

        dbt = DbtTaskGroup(
            group_id="dbt",
            project_config=ProjectConfig(
                dbt_project_path=PROJECT / "dbt",
                # Packages come from `make dbt-deps` (pinned in package-lock.yml), not from
                # a network call at every parse and every task.
                install_dbt_deps=False,
            ),
            profile_config=ProfileConfig(
                profile_name="customer_360",
                target_name=target,
                profiles_yml_filepath=PROJECT / "dbt" / "profiles.yml",
            ),
            execution_config=ExecutionConfig(
                execution_mode=ExecutionMode.LOCAL,
                invocation_mode=InvocationMode.SUBPROCESS,
                dbt_executable_path=str(DBT),
            ),
            render_config=RenderConfig(
                load_method=LoadMode.DBT_LS,
                dbt_executable_path=str(DBT),
                invocation_mode=InvocationMode.SUBPROCESS,
                # One task per model running `dbt build --select <model>`: the model, then
                # its tests, so a failing test stops its children, as in a plain dbt build.
                test_behavior=TestBehavior.BUILD,
                # A test with several parents (relationships, the reconciliation tests)
                # becomes its own task after all of them, instead of running inside each
                # parent's build before the other parent is rebuilt.
                should_detach_multiple_parents_tests=True,
                # One `dbt source freshness` task per source table: a stale source blocks
                # only the models that read it.
                source_rendering_behavior=SourceRenderingBehavior.WITH_TESTS_OR_FRESHNESS,
            ),
            operator_args=writes,
        )

        [*ingests, load_usage] >> dbt
        # Phase 6 adds LLM enrichment after dbt.

    return dag


for _target in TARGETS:
    globals()[TARGETS[_target]["dag_id"]] = build_dag(_target)
