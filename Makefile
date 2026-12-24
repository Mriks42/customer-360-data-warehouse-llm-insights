# Entry points for every phase. `make help` lists targets.
#
# Regenerate every source from scratch:   make clean-sources sources
# Fast dev-scale run (1% of customers):   make sources SAMPLE_PCT=1 TARGET_EVENTS=500000
# Load everything into Snowflake RAW:     make ingest-all   (Phase 2)
# Sessions + daily usage features:        make spark-usage load-usage   (Phase 3)
# dbt on a local DuckDB copy of RAW:       make duckdb-raw dbt-build-duckdb   (Phase 4)
# The daily DAG, backfilled locally:       make airflow-up airflow-backfill START=.. END=..   (Phase 5)

.DEFAULT_GOAL := help
RUN := uv run --env-file .env

TARGET_EVENTS ?= 20000000
SAMPLE_PCT ?= 100
WORKERS ?= 0
CHUNK ?= month

.PHONY: help setup up down generate load-postgres api validate sources clean-sources \
        test test-integration test-snowflake lint format check-determinism \
        snowflake-keygen snowflake-whoami snowflake-init seed-salesforce ingest ingest-all \
        check-ingestion spark-usage load-usage check-usage check-usage-snowflake \
        snowflake-keygen-dbt duckdb-raw dbt-deps dbt-build-duckdb dbt-build-snowflake \
        dbt-debug-snowflake dbt-docs test-dbt check-identity check-dbt-parity \
        airflow-build airflow-up airflow-down airflow-test airflow-backfill airflow-runs \
        check-backfill ci-sample ci-build

help:
	@grep -E '^[a-zA-Z_-]+:.*## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*## "}; {printf "  %-18s %s\n", $$1, $$2}'

setup: ## Install Python 3.11 and dependencies with uv
	uv sync

.env:
	@echo "Missing .env: copy .env.example to .env and fill in the values."; exit 1

up: .env ## Start Postgres and wait until it is healthy
	docker compose up -d --wait postgres

down: ## Stop all containers, Airflow included (keeps the Postgres and Airflow volumes)
	docker compose --profile airflow --profile airflow-cli down

generate: ## Run all generators in dependency order
	uv run python -m generators.pipeline --target-events $(TARGET_EVENTS) \
		--customer-sample-pct $(SAMPLE_PCT) --workers $(WORKERS)

load-postgres: up ## Load Olist + generated customer_accounts into Postgres
	$(RUN) python -m sources.postgres.load_olist

api: .env ## (Re)build and start the helpdesk API on the generated tickets
	docker compose up -d --build --force-recreate --wait helpdesk-api

validate: .env ## Cross-source identity checks (PASS/FAIL report)
	$(RUN) python -m scripts.validate_sources

sources: up generate load-postgres api validate ## Start, generate, load, serve, validate

clean-sources: ## Stop containers, delete the Postgres volume and all generated data
	docker compose down -v
	rm -rf data/generated data/landing

test: ## Unit tests (no Docker needed)
	uv run pytest

test-integration: up ## Integration tests against the Docker Postgres
	$(RUN) pytest -m integration

test-snowflake: .env ## Integration tests against the Snowflake account in .env
	$(RUN) pytest -m snowflake

lint: ## ruff lint + format check
	uv run ruff check .
	uv run ruff format --check .

format: ## Apply ruff formatting and safe fixes
	uv run ruff format .
	uv run ruff check --fix .

check-determinism: ## Generate twice at dev scale (different worker counts), compare checksums
	uv run python -m scripts.check_determinism

# --- Phase 2: ingestion into Snowflake RAW ------------------------------------------

snowflake-keygen: ## Create the service user's key pair (~/.snowflake) and print the public key
	uv run python -m scripts.snowflake_keygen

snowflake-whoami: .env ## Check the Snowflake key-pair login
	$(RUN) python -m ingestion.cli whoami

snowflake-init: .env ## Create the RAW stage, file formats and tables (RECREATE=1 replaces tables)
	$(RUN) python -m ingestion.cli init $(if $(RECREATE),--recreate,)

seed-salesforce: .env ## Upsert the 1,000 generated contacts into the Salesforce org
	$(RUN) python -m sources.salesforce.seed_contacts

ingest: .env ## Load one source: make ingest SOURCE=helpdesk [START=2017-01-01 END=2017-02-01 CHUNK=day]
	@test -n "$(SOURCE)" || (echo "Set SOURCE (postgres, helpdesk, marketing, usage_logs, fx, salesforce, usage_features, all)"; exit 1)
	$(RUN) python -m ingestion.cli load --source $(SOURCE) --chunk $(CHUNK) \
		$(if $(START),--start $(START),) $(if $(END),--end $(END),)

ingest-all: .env ## Load every source for the whole simulated history
	$(RUN) python -m ingestion.cli load --source all --chunk $(CHUNK)

check-ingestion: .env ## Phase 2 done-when: load everything twice, compare counts, reconcile with sources
	$(RUN) python -m scripts.check_ingestion

# --- Phase 3: PySpark sessions and daily usage features -----------------------------
# Spark needs Java 21 (brew install openjdk@21). spark/session.py finds Homebrew's JDK on
# its own; set JAVA_HOME to use another one. START/END are São Paulo days.

spark-usage: ## Raw usage logs -> sessions + customer daily (Parquet in data/spark) [START= END= CHUNK=month]
	uv run python -m spark.job --chunk $(CHUNK) \
		$(if $(START),--start $(START),) $(if $(END),--end $(END),)

load-usage: .env ## Load Spark's output into RAW.USAGE_SESSIONS / USAGE_CUSTOMER_DAILY [START= END= CHUNK=month]
	$(RUN) python -m ingestion.cli load --source usage_features --chunk $(CHUNK) \
		$(if $(START),--start $(START),) $(if $(END),--end $(END),)

check-usage: ## Phase 3 checks on the full data, local only (after make spark-usage)
	uv run python -m scripts.check_usage

check-usage-snowflake: .env ## Phase 3 checks: local, then load into Snowflake twice and compare
	$(RUN) python -m scripts.check_usage --snowflake

# --- Phase 4: dbt ----------------------------------------------------------------------
# dbt runs from the repo root with the profile in dbt/profiles.yml (env vars only, no
# secrets). DuckDB is the default target: local and free. Snowflake only when named.

export DUCKDB_PATH ?= $(CURDIR)/data/duckdb/customer_360.duckdb
DBT := $(RUN) dbt
DBT_DIRS := --project-dir dbt --profiles-dir dbt

snowflake-keygen-dbt: ## Create the dbt service user's key pair (~/.snowflake) and print the public key
	uv run python -m scripts.snowflake_keygen --user dbt

duckdb-raw: .env ## RAW in local DuckDB from the sources (needs make up api, make spark-usage)
	$(RUN) python -m ingestion.cli init --target duckdb --recreate
	$(RUN) python -m ingestion.cli load --target duckdb --source all --chunk all
	$(RUN) python -m ingestion.cli load --target duckdb --source usage_features --chunk all

dbt-deps: ## Install dbt packages (dbt_utils), pinned in dbt/package-lock.yml
	$(DBT) deps $(DBT_DIRS)

dbt-build-duckdb: dbt-deps ## dbt build (models, snapshots, tests) on the local DuckDB file
	$(DBT) build $(DBT_DIRS) --target duckdb $(if $(SELECT),--select $(SELECT),)

test-dbt: dbt-deps ## dbt-on-DuckDB tests (snapshot history), no Docker or network
	uv run pytest -m dbt

dbt-debug-snowflake: .env ## Check dbt's Snowflake connection (SVC_C360_DBT)
	$(DBT) debug $(DBT_DIRS) --target snowflake

dbt-build-snowflake: .env dbt-deps ## dbt build on Snowflake (uses warehouse credits)
	$(DBT) build $(DBT_DIRS) --target snowflake $(if $(SELECT),--select $(SELECT),)

check-identity: ## Phase 4: score identity resolution (DuckDB build) against the generator's truth
	uv run python -m scripts.check_identity

check-dbt-parity: .env ## Phase 4: every dbt model identical on DuckDB and Snowflake (fingerprints)
	$(RUN) python -m scripts.check_dbt_parity

dbt-docs: dbt-deps ## Generate the dbt docs site from DuckDB and serve it on :8080
	$(DBT) docs generate $(DBT_DIRS) --target duckdb
	$(DBT) docs serve $(DBT_DIRS) --port 8080

# --- Phase 5: Airflow + CI ---------------------------------------------------------------
# Airflow runs in Docker (profile `airflow` in docker-compose.yml) with the repo mounted, so
# DAG and pipeline edits need no rebuild; only a change to uv.lock or airflow/ does.
# Two DAGs from one file: c360_daily (Snowflake) and c360_daily_local (DuckDB).

AIRFLOW := docker compose --profile airflow
AIRFLOW_CLI := docker compose run --rm -q
DAG ?= c360_daily_local
REPROCESS ?= completed

airflow-build: .env ## Build the Airflow image (Airflow 3.4, Cosmos, Java 21, project venv)
	$(AIRFLOW) build airflow-init

airflow-up: .env dbt-deps ## Start Airflow + the sources; UI on http://localhost:8081
	$(AIRFLOW) up -d --wait

airflow-down: ## Stop Airflow only (the sources keep running)
	$(AIRFLOW) stop airflow-apiserver airflow-scheduler airflow-dag-processor airflow-db

airflow-test: .env dbt-deps ## DAG integrity tests, inside the Airflow image (parses as the scheduler does)
	$(AIRFLOW_CLI) -e AIRFLOW__COSMOS__ENABLE_CACHE_DBT_LS=False -w /opt/c360/airflow \
		airflow-cli python -m pytest

# START and END are business days (São Paulo dates), both included. A run's logical date
# is São Paulo midnight (02:00 or 03:00 UTC), so the range is passed as 00:00 UTC on START
# to 12:00 UTC on END: exactly those days, whatever the DST offset.
# REPROCESS=completed re-runs days that already ran (the point of a backfill here).
# Airflow 3 holds a paused DAG's backfill runs in the queue, so the DAG is unpaused first.
# That can't start anything else: end_date is in the past and catchup is off.
# --max-active-runs 1: a backfill has its own run limit, and the DAG's max_active_runs=1
# doesn't apply to it. Days must run one at a time (full rebuilds, one DuckDB writer).
airflow-backfill: ## Backfill business days: make airflow-backfill START=2017-10-14 END=2017-10-16 [DAG=c360_daily]
	@test -n "$(START)" -a -n "$(END)" || (echo "Set START and END (YYYY-MM-DD, inclusive)"; exit 1)
	$(AIRFLOW) exec airflow-scheduler airflow dags unpause $(DAG)
	$(AIRFLOW) exec airflow-scheduler airflow backfill create --dag-id $(DAG) \
		--from-date $(START)T00:00:00+00:00 --to-date $(END)T12:00:00+00:00 \
		--reprocess-behavior $(REPROCESS) --max-active-runs 1

airflow-runs: ## List the DAG's runs and their states [DAG=c360_daily]
	$(AIRFLOW) exec airflow-scheduler airflow dags list-runs $(DAG)

ci-sample: ## Re-cut the committed ~1% Olist sample for CI from data/olist/
	uv run python -m scripts.make_ci_sample

ci-build: .env up ## What CI runs: the whole pipeline on the Olist sample, dbt build on DuckDB (data/ci/)
	$(RUN) scripts/ci_build.sh

check-backfill: .env ## Phase 5: backfill START..END twice through Airflow; every table must be unchanged [DAG=]
	@test -n "$(START)" -a -n "$(END)" || (echo "Set START and END (YYYY-MM-DD, inclusive)"; exit 1)
	$(RUN) python -u -m scripts.check_backfill --dag $(DAG) --start $(START) --end $(END)
