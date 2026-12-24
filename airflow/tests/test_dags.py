"""DAG integrity tests for airflow/dags/c360_daily.py.

They run inside the Airflow image (`make airflow-test`), the only place where Airflow,
Cosmos and the project venv exist together, so parsing here is parsing as the scheduler
does it: Cosmos really runs `dbt ls` on the mounted dbt project.

What they pin down: both DAGs import; the task graph has the intended shape; the settings
that make backfills safe (data-interval timetable in São Paulo time, one run at a time,
retries, timeouts, the DuckDB pool); each run's window is the right business day, also
across Brazil's daylight-saving changes; Slack alerts are attached only with a webhook.
"""

from __future__ import annotations

from datetime import timedelta

import c360_daily
import pendulum
import pytest
from airflow.timetables.base import DataInterval, TimeRestriction
from airflow.timetables.interval import CronDataIntervalTimetable

SP = "America/Sao_Paulo"
DAG_IDS = {"c360_daily": "snowflake", "c360_daily_local": "duckdb"}
COMMON_INGESTS = {
    "ingest_postgres",
    "ingest_helpdesk",
    "ingest_marketing",
    "ingest_fx",
    "ingest_salesforce",
}


def sp(*args) -> pendulum.DateTime:
    return pendulum.datetime(*args, tz=SP)


def dbt_tasks(dag):
    return [t for t in dag.tasks if t.task_id.startswith("dbt.")]


def kind(task) -> str:
    return type(task).__name__


# --- Parsing -----------------------------------------------------------------------------


def test_dags_import_without_errors(dagbag):
    assert dagbag.import_errors == {}
    assert set(dagbag.dag_ids) == set(DAG_IDS)


# --- Shape -------------------------------------------------------------------------------


@pytest.mark.parametrize("dag_id", DAG_IDS)
def test_ingest_tasks_per_target(dagbag, dag_id):
    dag = dagbag.dags[dag_id]
    ingests = {t for t in dag.task_ids if t.startswith("ingest_")}
    if DAG_IDS[dag_id] == "snowflake":
        # Raw usage logs are uploaded to the stage; DuckDB has no stage.
        assert ingests == COMMON_INGESTS | {"ingest_usage_logs"}
    else:
        assert ingests == COMMON_INGESTS


@pytest.mark.parametrize("dag_id", DAG_IDS)
def test_usage_branch_is_a_chain(dagbag, dag_id):
    dag = dagbag.dags[dag_id]
    assert dag.get_task("wait_for_usage_partitions").downstream_task_ids == {"spark_usage"}
    assert dag.get_task("spark_usage").downstream_task_ids == {"load_usage_features"}
    assert dag.get_task("wait_for_usage_partitions").upstream_task_ids == set()


@pytest.mark.parametrize("dag_id", DAG_IDS)
def test_dbt_starts_only_after_every_load(dagbag, dag_id):
    dag = dagbag.dags[dag_id]
    loads = {t for t in dag.task_ids if t.startswith("ingest_")} | {"load_usage_features"}
    dbt = dbt_tasks(dag)
    roots = [t for t in dbt if not (t.upstream_task_ids & {d.task_id for d in dbt})]
    assert roots, "the dbt group has no entry tasks"
    for task in roots:
        assert task.upstream_task_ids == loads, task.task_id
    # ...and nothing else is downstream of the loads (Phase 6 will add LLM enrichment).
    for load in loads:
        assert all(d.startswith("dbt.") for d in dag.get_task(load).downstream_task_ids)


@pytest.mark.parametrize("dag_id", DAG_IDS)
def test_dbt_rendering(dagbag, dag_id):
    dag = dagbag.dags[dag_id]
    ids = set(dag.task_ids)
    kinds = {kind(t) for t in dbt_tasks(dag)}
    assert kinds == {"DbtBuildLocalOperator", "DbtSourceLocalOperator", "DbtTestLocalOperator"}
    # Models and the snapshot run `dbt build` (model + its own tests) one task each.
    for node in ("stg_postgres__orders_model", "int_customer_identity_model",
                 "mart_customer_360_model", "snap_salesforce_contacts_snapshot"):  # fmt: skip
        assert f"dbt.{node}_build" in ids
    # Freshness per source table, upstream of the staging model that reads it.
    orders_freshness = dag.get_task("dbt.postgres_postgres_orders_source")
    assert kind(orders_freshness) == "DbtSourceLocalOperator"
    assert "dbt.stg_postgres__orders_model_build" in orders_freshness.downstream_task_ids
    # A relationships test waits for both of its models instead of running inside one.
    rel = dag.get_task(
        "dbt.relationships_mart_customer_360_customer_key__customer_key__ref_dim_customers__test"
    )
    assert {"dbt.mart_customer_360_model_build", "dbt.dim_customers_model_build"} <= (
        rel.upstream_task_ids
    )


def test_dbt_runs_from_the_project_venv(dagbag):
    task = dagbag.dags["c360_daily_local"].get_task("dbt.mart_customer_360_model_build")
    assert str(task.dbt_executable_path) == "/opt/c360-venv/bin/dbt"
    assert task.profile_config.target_name == "duckdb"
    snow = dagbag.dags["c360_daily"].get_task("dbt.mart_customer_360_model_build")
    assert snow.profile_config.target_name == "snowflake"


# --- Settings that make runs and backfills safe -------------------------------------------


@pytest.mark.parametrize("dag_id", DAG_IDS)
def test_schedule_and_run_settings(dagbag, dag_id):
    dag = dagbag.dags[dag_id]
    assert isinstance(dag.timetable, CronDataIntervalTimetable)
    assert dag.timetable._expression == "0 0 * * *"
    assert dag.timetable._timezone.name == SP
    assert dag.start_date == sp(2016, 9, 1)
    assert dag.end_date == sp(2018, 10, 31)
    assert dag.catchup is False
    assert dag.max_active_runs == 1
    assert dag.is_paused_upon_creation is True


@pytest.mark.parametrize("dag_id", DAG_IDS)
def test_every_task_retries_and_has_a_time_limit(dagbag, dag_id):
    for task in dagbag.dags[dag_id].tasks:
        assert task.retries == 2, task.task_id
        if kind(task) == "BashSensor":
            assert task.mode == "reschedule"
            assert task.timeout == timedelta(hours=24).total_seconds()
            assert task.retry_exit_code == 3  # spark.read_plan's NOT_READY_EXIT
        else:
            assert task.execution_timeout == timedelta(minutes=30), task.task_id


def test_duckdb_writers_share_one_slot(dagbag):
    local = dagbag.dags["c360_daily_local"]
    no_duckdb = {"wait_for_usage_partitions", "spark_usage"}  # read/write files only
    for task in local.tasks:
        expected = "default_pool" if task.task_id in no_duckdb else "duckdb"
        assert task.pool == expected, task.task_id
    assert all(t.pool == "default_pool" for t in dagbag.dags["c360_daily"].tasks)


# --- One run = one business day ------------------------------------------------------------


def intervals(dag, first: pendulum.DateTime, count: int) -> list[DataInterval]:
    """The data intervals the scheduler (or a backfill) would create, starting at `first`."""
    restriction = TimeRestriction(earliest=dag.start_date, latest=dag.end_date, catchup=True)
    out, last = [], None
    while len(out) < count:
        info = dag.timetable.next_dagrun_info(
            last_automated_data_interval=last, restriction=restriction
        )
        assert info is not None
        last = info.data_interval
        if last.start >= first:
            out.append(last)
    return out


@pytest.mark.parametrize(
    "first",
    [
        sp(2017, 10, 13),  # DST began 2017-10-15: that day has 23 hours, no local midnight
        sp(2018, 2, 16),  # DST ended 2018-02-18: 2018-02-17 has 25 hours
    ],
)
def test_runs_tile_business_days_across_dst(dagbag, first):
    dag = dagbag.dags["c360_daily"]
    days = [c360_daily.business_day(i.start) for i in intervals(dag, first, 4)]
    start = first.date()
    assert days == [(start + timedelta(days=n)).isoformat() for n in range(4)]
    for i in intervals(dag, first, 4):
        # Each interval ends where the next business day begins.
        assert c360_daily.business_day(i.end) == (
            pendulum.parse(c360_daily.business_day(i.start)).add(days=1).date().isoformat()
        )


def test_first_and_last_runs(dagbag):
    dag = dagbag.dags["c360_daily"]
    first = intervals(dag, dag.start_date, 1)[0]
    assert c360_daily.business_day(first.start) == "2016-09-01"
    restriction = TimeRestriction(earliest=dag.start_date, latest=dag.end_date, catchup=True)
    last = DataInterval(sp(2018, 10, 31), sp(2018, 11, 1))
    # 2018-10-31 is the last simulated day: nothing is ever scheduled after it.
    assert (
        dag.timetable.next_dagrun_info(last_automated_data_interval=last, restriction=restriction)
        is None
    )


def render(dag, task_id: str, start: pendulum.DateTime, end: pendulum.DateTime) -> str:
    task = dag.get_task(task_id)
    context = {"data_interval_start": start, "data_interval_end": end}
    return task.render_template(task.bash_command, context, jinja_env=dag.get_template_env())


def test_commands_get_the_business_day(dagbag):
    dag = dagbag.dags["c360_daily_local"]
    # The DST-start day: the interval begins at 01:00 local (= 03:00 UTC).
    start, end = sp(2017, 10, 15, 1), sp(2017, 10, 16)
    window = "--start 2017-10-15 --end 2017-10-16"
    assert render(dag, "ingest_postgres", start, end) == (
        "cd /opt/c360 && exec /opt/c360-venv/bin/python -m ingestion.cli load --target duckdb "
        f"--source postgres {window} --chunk day"
    )
    assert f"-m spark.job {window} --chunk day --driver-memory 3g" in render(
        dag, "spark_usage", start, end
    )
    assert f"-m spark.read_plan {window}" in render(dag, "wait_for_usage_partitions", start, end)
    assert f"--target duckdb --source usage_features {window}" in render(
        dag, "load_usage_features", start, end
    )
    snow = dagbag.dags["c360_daily"]
    assert f"--target snowflake --source usage_logs {window}" in render(
        snow, "ingest_usage_logs", start, end
    )


def test_business_day_is_the_sao_paulo_date():
    # 01:30 UTC is still the previous evening in São Paulo.
    assert c360_daily.business_day(pendulum.datetime(2017, 5, 11, 1, 30, tz="UTC")) == "2017-05-10"
    assert c360_daily.business_day(pendulum.datetime(2017, 5, 11, 3, 0, tz="UTC")) == "2017-05-11"


# --- Slack ---------------------------------------------------------------------------------


def test_no_slack_alert_without_a_webhook(monkeypatch):
    monkeypatch.delenv("SLACK_WEBHOOK_URL", raising=False)
    assert c360_daily.failure_callbacks() == []


def test_slack_alert_with_a_webhook(monkeypatch, dagbag):
    from airflow.providers.slack.notifications.slack_webhook import SlackWebhookNotifier

    monkeypatch.setenv("SLACK_WEBHOOK_URL", "https://hooks.slack.com/services/T0/B0/x")
    (notifier,) = c360_daily.failure_callbacks()
    assert isinstance(notifier, SlackWebhookNotifier)
    assert notifier.slack_webhook_conn_id == "slack_alerts"

    class TI:
        task_id = "ingest_postgres"
        try_number = 3
        log_url = "http://localhost:8081/dags/c360_daily/runs/x/tasks/ingest_postgres"

    dag = dagbag.dags["c360_daily"]
    text = (
        dag.get_template_env()
        .from_string(notifier.text)
        .render(dag=dag, ti=TI(), data_interval_start=sp(2017, 10, 15, 1))
    )
    assert text == (
        ":red_circle: *c360_daily* task `ingest_postgres` failed for business day 2017-10-15 "
        f"(try 3).\n<{TI.log_url}|Open the log>"
    )
