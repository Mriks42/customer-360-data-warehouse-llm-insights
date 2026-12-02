# Phase 1 entry points. `make help` lists targets.
#
# Regenerate every source from scratch:   make clean-sources sources
# Fast dev-scale run (1% of customers):   make sources SAMPLE_PCT=1 TARGET_EVENTS=500000

.DEFAULT_GOAL := help
RUN := uv run --env-file .env

TARGET_EVENTS ?= 20000000
SAMPLE_PCT ?= 100
WORKERS ?= 0

.PHONY: help setup up down generate load-postgres api validate sources clean-sources \
        test test-integration lint format check-determinism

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

lint: ## ruff lint + format check
	uv run ruff check .
	uv run ruff format --check .

format: ## Apply ruff formatting and safe fixes
	uv run ruff format .
	uv run ruff check --fix .

check-determinism: ## Generate twice at dev scale (different worker counts), compare checksums
	uv run python -m scripts.check_determinism
