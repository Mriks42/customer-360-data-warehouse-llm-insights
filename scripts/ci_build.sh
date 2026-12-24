#!/usr/bin/env bash
# The whole pipeline at fixture scale, ending in `dbt build` on DuckDB: what CI runs on
# every pull request (.github/workflows/ci.yml), and what `make ci-build` runs locally.
#
#   1. generators on the committed ~1% Olist sample (tests/fixtures/olist_sample/)
#   2. Postgres: load the sample into its own database (c360_ci), never the dev one
#   3. helpdesk API: the real FastAPI app on port 8001, serving the generated tickets
#   4. Spark: sessions and daily usage features from the generated usage logs
#   5. RAW in DuckDB with the Phase 2 extractors; Salesforce from the stand-in (no org in CI)
#   6. dbt deps + dbt build (every model, the snapshot, every test) on DuckDB
#   7. identity resolution scored against the generator's ground truth
#
# Everything is written under data/ci/ (and Postgres database c360_ci), so a local run
# leaves the full-scale data, the dev database and a running Airflow alone.
# Needs: uv, Java 21, and a Postgres reachable with the POSTGRES_* variables (CI: a
# service container; locally: `make up`, with .env loaded by make).
set -euo pipefail

cd "$(dirname "$0")/.."
export C360_OLIST_DIR=tests/fixtures/olist_sample
export C360_DATA_DIR=data/ci
export DUCKDB_PATH="$PWD/data/ci/duckdb/customer_360.duckdb"
export POSTGRES_DB=c360_ci
export HELPDESK_API_TOKEN=ci-token
export HELPDESK_API_URL=http://localhost:8001
export HELPDESK_TICKETS_PATH="$PWD/data/ci/generated/helpdesk/tickets.jsonl"
export HELPDESK_RATE_LIMIT_PER_MIN=0
PY="uv run --frozen python"
started=$(date +%s)
step() { echo; echo "=== [$(( $(date +%s) - started ))s] $*"; }

step "1/7 generate sources from the Olist sample"
rm -rf data/ci
$PY -m generators.pipeline --target-events "${CI_TARGET_EVENTS:-200000}" --customer-sample-pct 100

step "2/7 load Postgres (database $POSTGRES_DB)"
$PY - <<'EOF'
import os
from sources.postgres.load_olist import connect
with connect(dbname="postgres", autocommit=True) as conn:
    name = os.environ["POSTGRES_DB"]
    if not conn.execute("select 1 from pg_database where datname = %s", (name,)).fetchone():
        conn.execute(f'create database "{name}"')
EOF
$PY -m sources.postgres.load_olist

step "3/7 start the helpdesk API on :8001"
uv run --frozen uvicorn sources.helpdesk_api.app:create_app_from_env --factory \
    --port 8001 --log-level warning &
api_pid=$!
trap 'kill $api_pid 2>/dev/null || true' EXIT
for _ in $(seq 1 30); do
    curl -sf http://localhost:8001/health >/dev/null && break
    sleep 1
done
curl -sf http://localhost:8001/health >/dev/null

step "4/7 Spark: sessions + daily usage features"
$PY -m spark.job --driver-memory "${CI_SPARK_DRIVER_MEMORY:-2g}"

step "5/7 RAW in DuckDB (Salesforce from the stand-in)"
$PY -m ingestion.cli init --target duckdb --recreate
$PY -m ingestion.cli load --target duckdb --source all --chunk all --salesforce-standin
$PY -m ingestion.cli load --target duckdb --source usage_features --chunk all

step "6/7 dbt build on DuckDB"
# dbt's artifacts go under data/ci/ too, and `dbt deps` (which deletes and reinstalls
# dbt/dbt_packages) runs only when the packages are missing, as on a fresh CI checkout.
# Locally, a running Airflow task may be using dbt/dbt_packages at that moment.
export DBT_TARGET_PATH="$PWD/data/ci/dbt/target" DBT_LOG_PATH="$PWD/data/ci/dbt/logs"
[ -d dbt/dbt_packages/dbt_utils ] || uv run --frozen dbt deps --project-dir dbt --profiles-dir dbt
uv run --frozen dbt build --project-dir dbt --profiles-dir dbt --target duckdb

step "7/7 identity resolution vs ground truth"
$PY -m scripts.check_identity

step "done"
