# Entry points for every phase. `make help` lists targets.
#
# Regenerate every source from scratch:   make clean-sources sources
# Fast dev-scale run (1% of customers):   make sources SAMPLE_PCT=1 TARGET_EVENTS=500000
# Load everything into Snowflake RAW:     make ingest-all   (Phase 2)
# Sessions + daily usage features:        make spark-usage load-usage   (Phase 3)
# dbt on a local DuckDB copy of RAW:       make duckdb-raw dbt-build-duckdb   (Phase 4)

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
        dbt-debug-snowflake dbt-docs test-dbt check-identity check-dbt-parity

help:
	@grep -E '^[a-zA-Z_-]+:.*## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*## "}; {printf "  %-18s %s\n", $$1, $$2}'

setup: ## Install Python 3.11 and dependencies with uv
	uv sync

.env:
	@echo "Missing .env: copy .env.example to .env and fill in the values."; exit 1

up: .env ## Start Postgres and wait until it is healthy
	docker compose up -d --wait postgres

down: ## Stop containers (keeps the Postgres volume)
	docker compose down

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
