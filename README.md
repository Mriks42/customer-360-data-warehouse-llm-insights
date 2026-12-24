# Customer 360 Data Warehouse with LLM Insights

A data engineering portfolio project. It combines five source systems (an operational
database, a CRM, a support helpdesk, product usage logs, marketing exports) into one view
per customer in Snowflake, then adds an LLM layer for unstructured text and
natural-language questions.

Each source identifies customers differently, on purpose. Resolving those identities is
the core of the project.

## What's real and what's generated

| Source | Real or generated | Customer identifier |
|---|---|---|
| Postgres (orders, customers, items, payments, reviews, products, sellers, geolocation) | **Real**: [Olist Brazilian E-Commerce dataset](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce) (Kaggle) | `customer_unique_id` |
| Postgres `customer_accounts` (email, name) | **Generated** | `customer_unique_id` + email |
| Salesforce contacts (top 1,000 customers by spend) | **Generated** from real spend | `Email` |
| Helpdesk tickets (mock API) | **Generated**, tied to real late deliveries and bad reviews | requester email |
| Product usage logs (clickstream) | **Generated**, tied to real orders | `device_id`; `sha256(email)` on logins |
| Marketing exports (campaigns, email events, ad spend) | **Generated**, tied to real orders and revenue | `sha256(email)` |

**Insights that use generated sources reflect the generation rules described below, not
real customer behavior.** For example, ad spend is defined as ~10% of each day's real
revenue, so return on ad spend is a consequence of that rule. Only the Olist tables are
real.

## Status

| Phase | Status |
|---|---|
| 1. Sources: Postgres, generators, mock helpdesk API | **Done** |
| 2. Ingestion into Snowflake `raw` | **Done** |
| 3. PySpark sessionization of usage logs | **Done** |
| 4. dbt: staging, identity resolution, star schema, Customer 360 mart | **Done** |
| 5. Airflow + CI | **Built, verified locally and on GitHub Actions**; the Snowflake DAG and a real Slack alert still to verify |
| 6. LLM layer | Not started |
| 7. BI-ready marts, text-to-SQL | Not started |

## Quick start

Prerequisites: Docker, [uv](https://docs.astral.sh/uv/), and the 9 Olist CSVs from Kaggle
in `data/olist/`.

```bash
cp .env.example .env      # then fill in values (any local password / long random token)
make setup                # Python 3.11 + dependencies, pinned by uv.lock
make sources              # start Postgres, generate everything, load, serve the API, validate
```

To regenerate every source from scratch: `make clean-sources sources` (about 1.5 minutes
on a 10-core laptop). For a fast dev-scale run: `make sources SAMPLE_PCT=1 TARGET_EVENTS=500000`.

| Target | What it does |
|---|---|
| `make sources` | Start Postgres → run all generators → load Postgres → start the helpdesk API → validate |
| `make generate` | Run the generators only (`generators/pipeline.py`) |
| `make load-postgres` | Load Olist + `customer_accounts` into Postgres |
| `make api` | Rebuild and start the helpdesk API container |
| `make validate` | Cross-source identity checks (PASS/FAIL report) |
| `make check-determinism` | Generate twice, compare every file's sha256 |
| `make test` / `make test-integration` / `make lint` | Unit tests / Postgres tests / ruff |
| `make clean-sources` | Stop containers, delete the Postgres volume and all generated data |
| `make seed-salesforce` | Upsert the 1,000 generated contacts into the Salesforce org (Phase 2) |
| `make ingest-all` | Load every source into Snowflake `RAW` for the whole simulated history |
| `make ingest SOURCE=helpdesk START=2017-11-01 END=2017-12-01 CHUNK=day` | Load one source for one window |
| `make check-ingestion` | Load everything twice, compare counts, reconcile with the sources (PASS/FAIL) |
| `make test-snowflake` | Small integration tests against the Snowflake account in `.env` |
| `make spark-usage` | Raw usage logs → sessions + daily customer features as Parquet (PySpark, Phase 3) |
| `make load-usage` | Load the Spark output into `RAW.USAGE_SESSIONS` and `RAW.USAGE_CUSTOMER_DAILY` |
| `make check-usage` / `make check-usage-snowflake` | Phase 3 checks on the full data / plus load twice and compare (PASS/FAIL) |
| `make duckdb-raw` | Build RAW in a local DuckDB file with the Phase 2 extractors (Phase 4) |
| `make dbt-build-duckdb` / `make dbt-build-snowflake` | `dbt build` (models, snapshot, tests) locally / on Snowflake |
| `make check-identity` / `make check-dbt-parity` | Identity resolution vs ground truth / every dbt model identical on both engines |
| `make airflow-up` / `make airflow-down` | Start Airflow with the sources (UI on http://localhost:8081) / stop Airflow (Phase 5) |
| `make airflow-backfill START=2017-10-14 END=2017-10-16 [DAG=c360_daily]` | Run business days through Airflow (default: the local DuckDB DAG) |
| `make airflow-test` / `make check-backfill START= END=` | DAG tests inside the Airflow image / backfill twice, every table must be unchanged |
| `make ci-build` | What CI runs: the whole pipeline on the 1% Olist sample, `dbt build` on DuckDB |

Phase 2 needs two free accounts (Salesforce Developer Edition and a Snowflake trial); the
one-time setup is in [Phase 2: How to run](#how-to-run). Phase 3 needs Java 21
(`brew install openjdk@21`).

---

## Phase 1: Sources

### What was built

| Source | Where it lives | Volume (from the latest run) |
|---|---|---|
| Postgres (Olist) | Docker `postgres:16`, schema `olist` | 10 tables; 99,441 orders, 1,000,163 geolocation rows |
| `customer_accounts` | Postgres | 96,096 people behind 99,441 per-order `customer_id`s |
| Salesforce contacts | `data/generated/crm/salesforce_contacts.csv` (pushed to Salesforce in Phase 2) | 1,000 contacts |
| Helpdesk tickets | `data/generated/helpdesk/tickets.jsonl`, served by FastAPI on :8000 | 18,681 tickets, 86,473 comments |
| Usage logs | `data/landing/usage_logs/dt=YYYY-MM-DD/*.jsonl.gz` | 19,988,753 events, 1,548 files, 1.03 GB gzipped |
| Marketing exports | `data/landing/marketing/<table>/dt=YYYY-MM-DD/*.csv` | 145 campaigns, 679,192 email events, 3,232 attributed orders, 2,373 ad-spend rows |

`data/landing/` mirrors the layout of the future Snowflake stage (the file landing zone),
so Phase 2 can upload it as-is.
Phase 1 needs no cloud account and costs nothing.

### How identity keys line up

**One identity spine.** `generators/identity.py` runs first and writes
`data/generated/identity/` with customers (name, email, `email_sha256`, marketing opt-in),
devices, and 19,219 marketing-only prospects. Every other generator and the Postgres
loader read these files; nothing else invents identifiers. Keys therefore line up by
construction, and the spine is a ground truth for measuring identity resolution in Phase 4.

**Per-entity seeds, not one global random stream.** Every draw comes from
`random.Random(f"{seed}|{namespace}|{entity_key}")`. With a single `random.seed(42)`, adding
one draw anywhere would shift every later value, and parallel workers would change the
output. Per-entity seeding makes each customer's data independent of iteration order,
worker count and sample size. `make check-determinism` proves it: two runs (one worker vs.
all CPUs) produce 4,623 files with identical sha256 hashes.

**Emails** use the RFC 2606 reserved domains `example.com/.org/.net`, so a generated
address can never belong to a real person. **One hashing rule** is used everywhere:
`sha256(lower(trim(email)))`.

**Deliberate, documented noise** gives identity resolution real work, at known rates so
match quality can be measured:

| Source | Identifier | Noise |
|---|---|---|
| Postgres, Salesforce | email | none (systems of record) |
| Helpdesk | `requester_email` | 5% mixed case or surrounding whitespace (observed: 5.13%) |
| Usage logs | `device_id`; `user_hash` on `login` events only | sessions before a login are anonymous; 956,732 anonymous visitors never log in |
| Marketing | `user_hash` | prospects whose hash matches no customer |

**Time zones.** Olist timestamps are São Paulo local time with no offset. Generated sources
emit UTC, like real SaaS APIs and logs. An order placed at 21:30 local on 2017-05-10 has its
purchase event at `2017-05-11T00:30:00Z`. Phase 4 must convert before joining.

### Postgres schema decisions

- **`customer_accounts` is a separate table** (one row per person, holding the generated
  email). Olist's `customers` table is really "the customer as of one order": `customer_id`
  is unique per order (enforced with a `UNIQUE` constraint on `orders.customer_id`), so
  counting it overcounts people. `customers.customer_unique_id` is a foreign key to
  `customer_accounts`.
- **Mirror the source, don't fix it.** Olist column names (typos included, e.g.
  `product_name_lenght`) and values are kept. Cleanup happens in dbt staging, where it's
  tested.
- **Constraints only where the data satisfies them**, verified by profiling: composite key
  `(review_id, order_id)` because 789 `review_id`s repeat; no FK from products to the
  category translation (2 categories are missing from it); a surrogate key on
  `geolocation` (many rows per zip, no natural key).
- **Types:** zip prefixes as text (`01037` keeps its leading zero); money as
  `numeric(10,2)` for exact payment reconciliation; timestamps without time zone, as
  stored by Olist.
- **`orders.updated_at`** is a derived column (`GREATEST` of the lifecycle timestamps):
  Olist has no change-tracking column, and incremental extraction needs a watermark.
- **Loader:** Python + `COPY` in one transaction. It drops and recreates the schema, then
  checks every table's row count against its CSV. Reruns are idempotent, and a failed run
  rolls back to the previous state. The full load takes about 7 seconds.

### Generation rules

Every rate lives in one place: [generators/config.py](generators/config.py).

**Support tickets** ([generators/tickets.py](generators/tickets.py))
- At most one ticket per order. A ticket is created when the order was delivered after its
  estimated date (6,535 orders) or got a review score ≤ 2 (14,533 orders; 3,986 are both),
  plus a 2% random baseline of other orders (1,599). Total: 18,681.
- Topic follows the trigger: late → `delivery_delay`; bad review → product quality,
  damage, wrong item, missing item or refund; baseline → routine questions.
- Lifecycle: agent reply after hours, solved after 1–7 days, closed 4 days later.
- English templated text whose tone scales with severity (no LLM). The trigger, topic and
  severity go to `data/generated/truth/ticket_labels.csv` and are **not** served by the
  API, so Phase 6's LLM tagging can be scored against them.

**Usage logs** ([generators/usage_logs.py](generators/usage_logs.py))
- Every real order gets a checkout session ending in a `purchase` event at the order's
  exact timestamp (UTC), with a `login` just before it, plus Poisson(2) research sessions
  in the preceding 14 days.
- Customers also browse across their active window, and every email click opens a session
  with matching `utm_*` tags. 20% of sessions arrive from paid ads, tagged with the same
  campaign ids as the ad-spend export.
- A customer can only log in once their account exists (from their first checkout), so
  earlier activity is anonymous until the device is linked. This is the identity-stitching
  problem Phase 3/4 solve.
- **No `session_id`.** Spark must infer sessions (30-minute inactivity gap). About 1% of
  within-session gaps are 20–40 minutes, sessions cross midnight, and logins happen
  mid-session.
- Anonymous visitors fill up to `--target-events` (default 20M). Changing the scale never
  changes customer events (a unit test checks this).
- Rendered in parallel by month; gzip headers carry no timestamp, so files are
  byte-identical across runs.

**Marketing** ([generators/marketing.py](generators/marketing.py))
- A weekly email campaign (Tuesdays 10:00 São Paulo) plus Black Friday specials, each
  sent to a random 10–20% of subscribers. 60% of customers opt in, some before their first
  purchase.
- Opens ~20%, clicks ~12% of opens, unsubscribes ~0.2% of sends (observed: 20.2% opens).
  Unsubscribed people receive nothing afterwards.
- For 15% of orders by already-subscribed customers, a click on an email sent 0–7 days
  earlier is generated. Attribution is then computed like a platform would (last click
  within 7 days), giving 3,232 attributed orders.
- Ad spend: ~10% of each day's real revenue plus a 30 BRL/day base, split across paid
  search, paid social and display.
- Every day gets a file for every table, even when empty, so ingestion can tell "no data"
  from "missing file". Exports contain hashed emails only.

**Salesforce contacts** ([generators/crm.py](generators/crm.py))
- Top 1,000 customers by lifetime spend (payments on orders that weren't canceled or
  unavailable; ties broken by id). Tiers by rank: 100 Platinum, 300 Gold, 600 Silver.
  Account managers by regional territory.

### Mock helpdesk API

FastAPI, in memory, Bearer-token auth (`HELPDESK_API_TOKEN`). OpenAPI docs at
`http://localhost:8000/docs`.

| Endpoint | Purpose |
|---|---|
| `GET /health` | Liveness (no auth) |
| `GET /api/v2/tickets?updated_since=&updated_before=&limit=&cursor=` | Incremental list |
| `GET /api/v2/tickets/{ticket_id}` | One ticket |

- **Half-open window:** `updated_since` inclusive, `updated_before` exclusive. Daily
  windows `[D, D+1)` tile with no gaps or overlaps, which is what will make Airflow
  backfills idempotent.
- **Keyset (cursor) pagination** on `(updated_at, ticket_id)`, not page numbers: offsets
  skip or repeat rows when data changes between requests, and `ticket_id` breaks ties. The
  cursor also encodes the window it was issued for, so it can't be reused with different
  filters (HTTP 400).
- **Optional rate limit** (`HELPDESK_RATE_LIMIT_PER_MIN`) returns 429 with `Retry-After`,
  so the Phase 2 client has to retry with backoff.

```bash
curl -H "Authorization: Bearer $HELPDESK_API_TOKEN" \
  "localhost:8000/api/v2/tickets?updated_since=2017-11-24T00:00:00Z&updated_before=2017-11-25T00:00:00Z"
```

### Verification

`make validate` re-implements the rules independently (hashes with `hashlib`, the
Salesforce top-1,000 as SQL, time zones with `zoneinfo`) and checks across sources.
Latest run: **20/20 checks passed**, including:

- Postgres row counts equal the CSVs for all tables; 96,096 accounts, emails unique and
  canonical.
- The Salesforce file equals the top 1,000 by spend recomputed in SQL.
- All 18,681 ticket emails resolve to a customer after trim + lowercase; all 11,027
  order references belong to the requester.
- Walking the live API returns every ticket exactly once (38 pages).
- Every marketing hash is a customer or a prospect, and every attribution has the right
  customer and a last click within 7 days.
- 189,908 logins: all on the customer's own device and after their account exists.
- 99,441 purchase events: exactly one per real order, on the customer's device, at the
  exact UTC purchase time.

Tests: 72 unit tests (`make test`) on a hand-made 7-order fixture covering every edge case,
plus 3 Postgres integration tests (`make test-integration`).

### Known limitations

- **All 18,681 generated tickets end up `closed`.** Olist orders thin out after August 2018,
  so every ticket's lifecycle finishes before the simulated window ends (2018-10-31). The
  code keeps tickets `new`/`open`/`pending` when the window cuts them off (covered by a unit
  test), but with this data that never happens.
- Synthetic session times use each day's noon UTC offset for São Paulo, so the hour around
  a daylight-saving switch isn't modelled exactly. Real Olist timestamps (purchases) are
  converted exactly.
- Generated text and behavior are rule-based and simpler than real customers. Analyses of
  generated sources describe the rules, not the market.

---

## Phase 2: Ingestion into Snowflake

### What was built

Every source lands in `CUSTOMER_360.RAW`, incrementally, and re-running any load never
creates duplicates. Row counts are from the latest verification run.

| Source | Read with | Loaded | Raw table(s) | Rows |
|---|---|---|---|---|
| Postgres `orders`, `order_items`, `order_payments` | SQL, window on `orders.updated_at`; items and payments travel with their order | incremental | `POSTGRES_ORDERS`, `…_ORDER_ITEMS`, `…_ORDER_PAYMENTS` | 99,441 / 112,650 / 103,886 |
| Postgres `order_reviews` | SQL, window on `review_answer_timestamp` | incremental | `POSTGRES_ORDER_REVIEWS` | 99,224 |
| Postgres products, sellers, categories, geolocation, customers, accounts | whole table (no change timestamp) | full reload | `POSTGRES_*` (6 tables) | 1,231,817 |
| Helpdesk API | cursor pages, retries on 429 and 5xx | incremental (`updated_at`) | `HELPDESK_TICKETS` | 18,681 |
| Marketing exports | daily CSV files | incremental (file date) | `MARKETING_*` (4 tables) | 684,942 |
| Usage logs | daily gzip JSON-lines files | **stage only, no table** | `@RAW.LANDING/usage_logs/` | 1,548 files, 1.03 GB |
| Salesforce Contacts | SOQL, OAuth client credentials | full reload | `SALESFORCE_CONTACTS` | 1,000 |
| FX rates BRL→USD | Frankfurter API (ECB reference rates) | incremental (rate date) | `FX_RATES` | 555 business days |

Before ingestion, `make seed-salesforce` writes the 1,000 generated contacts into a
Salesforce Developer Edition org with a Bulk API 2.0 upsert matched on `Contact_Key__c`
(an External ID holding the lowercased email). Running it twice still leaves exactly 1,000
contacts. Ingestion then reads them back like any CRM extract.

### Why Snowflake, not BigQuery

The plan started on BigQuery and switched to Snowflake before any cloud code existed.
Snowflake's trial needs no payment card; the trade-off is that it has no permanent free tier
(30 days or $400 of usage), so cost guards matter more (below). Snowflake's **internal
stage** replaces a separate object store (GCS/S3) as the file landing zone, so the project
needs one cloud account instead of two.

### One load pattern for every source

```
extract window [start, end) ──► file ──PUT──► @RAW.LANDING ──COPY INTO──► temporary table
                                                                              │ rows loaded = rows extracted?
                                                                              ▼ (if not: roll back, mark failed)
           BEGIN;  DELETE raw rows in [start, end);  INSERT from temporary table;  COMMIT;
                                                                              │
                                                              RAW.LOAD_LOG: counts, status, timings
```

- **Replace by the data's own timestamp.** Incremental raw tables carry `_WINDOW_KEY`, the
  source value the window filters on (e.g. `orders.updated_at`). The DELETE removes exactly
  the raw rows in `[start, end)`, and the extract contains exactly the source rows in that
  range. So re-running any window is safe, *and the window size doesn't change the result*:
  daily windows for a scheduler, monthly windows or one window for a backfill.
- **DELETE + INSERT in one transaction, not MERGE.** MERGE needs a unique key, and some raw
  tables have none (Olist `review_id`s repeat). Readers see the old rows or the new ones,
  never a half-loaded table. Full-reload tables use the same code without a WHERE clause.
- **A fresh temporary table per load.** `COPY INTO` remembers which files it loaded into a
  table (for 64 days) and skips them. A new table has no such memory, so idempotency comes
  from the window replace, not from COPY's bookkeeping, which would break after 64 days or
  when a corrected file is re-exported under the same name.
- **Counts are checked before COMMIT**, and `LOAD_LOG` gets its final status inside the same
  transaction as the data, so the log and the table can't disagree. A `running` row is
  written before extraction starts, so failed extractions are recorded too.
- **Usage logs** are files, not a table: for each day in the window the stage folder is
  emptied, then re-uploaded. Spark (Phase 3) builds sessions from them; raw events never
  become warehouse tables. They can still be queried in place, without loading:
  `SELECT $1:event_type, COUNT(*) FROM @RAW.LANDING/usage_logs/dt=2017-11-24/ (FILE_FORMAT => 'RAW.FF_JSON') GROUP BY 1;`

### Design decisions inside the pattern

- **Raw keeps each source's own types.** Postgres lands as typed columns via Parquet (types
  travel with the data; no CSV quoting or NULL ambiguity, which matters because Olist review
  text has commas, quotes and newlines). Marketing CSVs land as text, so a format surprise
  from an outside platform never fails a load; casting and tests happen in dbt. API
  responses land as the original JSON in a `VARIANT` column, so new or nested fields (ticket
  comments) never break loading.
- **The raw DDL is the contract.** [ingestion/sql/raw_tables.sql](ingestion/sql/raw_tables.sql)
  is the only place raw columns are defined. Postgres extracts `SELECT` exactly those
  columns, Parquet files are written with those types, and every marketing file's header and
  row width are checked against them before upload. A renamed or dropped source column
  fails loudly instead of loading NULLs or shifting values.
- **Windows use each source's own clock.** Postgres stores São Paulo local time with no
  offset, so its windows are São Paulo days; the other sources use UTC days. Each source's
  windows still tile with no gaps, and dbt converts everything to UTC in Phase 4.
- **Where incremental, where full reload.** Incremental only where a trustworthy change
  timestamp exists (or a parent row has one). Tables without one are small and reloaded in
  full; guessing at changes would silently miss updates. Salesforce is reloaded in full too:
  1,000 rows, and a snapshot also reflects deleted contacts, which a "changed since" query
  would miss. dbt snapshots will build the change history on top.

### Traps found while building

- **The FX API's weekend fallback.** Asked for a window containing only Saturday and
  Sunday, Frankfurter returns the previous Friday's rate. That date is outside the window,
  so the window's DELETE wouldn't cover it and Friday would be duplicated. The extractor
  keeps only dates inside `[start, end)`. Weekends and holidays have no ECB rate at all;
  dbt carries the last rate forward.
- **Salesforce state picklists.** This org has State and Country picklists enabled, which
  rejects a free-text state like `RJ` without a country. The seed script reads the org's
  field list and sends `MailingCountryCode=BR` + `MailingStateCode` instead. Consequence for
  dbt: `MailingState` holds the state *name* ("Rio de Janeiro"); use `MailingStateCode`.
- **Floats only look rounded.** Snowflake prints `FLOAT` values cast to text with fewer
  digits (`-23.575122891`); the stored value is the exact double (`-23.575122890645748`),
  confirmed with an equality check against Postgres.

### Security

- **Snowflake:** the pipeline signs in as `SVC_C360_LOADER`, a `TYPE = SERVICE` user that
  cannot use a password at all, with an RSA key pair. Snowflake stores only the public key;
  the private key is encrypted and lives outside the repo (`make snowflake-keygen`). Its
  role `C360_LOADER` can use one warehouse and create objects in one schema, nothing else.
  Account setup is a reviewable script: [ingestion/sql/setup_snowflake.sql](ingestion/sql/setup_snowflake.sql).
- **Salesforce:** an External Client App with the OAuth 2.0 client credentials flow and
  only the `api` scope. The pipeline holds a revocable consumer key and secret, never a
  password. The app runs as the org's admin user because a Developer Edition has only two
  full licenses; a company would use a dedicated integration user with fewer permissions.
- Secrets live only in `.env` (gitignored); `.env.example` lists the names.

### Cost guards

- An account-level resource monitor: 10 credits a month, email at 50% and 80%, warehouses
  suspended at 100%. It covers warehouse compute only, not storage or serverless features.
- One X-Small warehouse that suspends after 60 idle seconds, with a 10-minute statement
  timeout.
- Measured: all Phase 2 work on Snowflake (the integration tests, a one-month smoke test,
  and the full verification below, which loads every source twice in about 47 minutes) used
  **1.363 credits** on `C360_WH` and none anywhere else, per `WAREHOUSE_METERING_HISTORY`
  read shortly after the run.

### Performance

The monthly-window run made 293 loads in 35 minutes; the one-window run made 18 loads in 11
minutes, most of it re-uploading the 1.2 GB of files. The median load took 4.3 seconds, and
nearly all of that is round trips: about a dozen small statements (create temporary table,
PUT, COPY, BEGIN, DELETE, INSERT, log, COMMIT…) at roughly 0.4 seconds each on an X-Small
warehouse, not data volume. Ways to speed up a backfill: larger windows (as run 2 shows),
fewer statements per load, and loading independent tables in parallel.

### Verification

`make check-ingestion` ([scripts/check_ingestion.py](scripts/check_ingestion.py)) loads every
source for the whole simulated history in month windows, counts everything, loads it all
again as **one** window, counts again, and then counts the same window in each source
system. Latest run: **all 25 checks passed.**

| Check | Snowflake | Source system |
|---|---|---|
| Row counts, 17 raw tables, after run 1 (month windows) | 2,352,196 in total | identical, table by table |
| Row counts after run 2 (one window) | identical to run 1, table by table | |
| Usage-log files in the stage, after each run | 1,548 | 1,548 local files |
| `SUM(payment_value)` | 16,008,872.12 | 16,008,872.12 (Postgres) |
| `SUM(price)` / `SUM(freight_value)` | 13,591,643.70 / 2,251,909.54 | identical (Postgres) |
| Earliest purchase / latest delivery | 2016-09-04 21:15:19 / 2018-10-17 13:22:46 | identical (Postgres) |
| Loads not `succeeded` in `LOAD_LOG` (both runs) | 0 | |

Identical counts across runs show that re-running is safe and that chunk size doesn't
matter; matching sums and timestamps show that types survived the trip (Parquet DECIMAL
stays exact, timestamps aren't shifted by time zones).

Tests: 78 new unit tests (150 in total) that need neither Snowflake nor Docker. The loader's
transaction logic runs against a fake connection that records every statement; the
helpdesk client runs against the real FastAPI app in-process, including rate limiting with a
fake clock. Plus 15 new Postgres integration tests (`make test-integration`), among them
"monthly windows cover every row exactly once", and 2 Snowflake integration tests
(`make test-snowflake`).

### How to run

One-time setup (each step is a form or a script; secrets go only into `.env`):

1. **Salesforce Developer Edition** (free, no card): on Contact, add `Tier__c` (picklist
   Platinum/Gold/Silver, restricted), `Account_Manager__c` (text 80), `Customer_Since__c`
   (date), and `Contact_Key__c` (text 80, unique case-insensitive, External ID). Create an
   External Client App with OAuth enabled, scope `api`, the client credentials flow, and a
   Run As user. Put `SALESFORCE_DOMAIN`, `SALESFORCE_CONSUMER_KEY` and
   `SALESFORCE_CONSUMER_SECRET` in `.env`, then run `make seed-salesforce`.
2. **Snowflake trial** (no card): `make snowflake-keygen` creates the key pair and prints
   the `ALTER USER` line; paste it into [setup_snowflake.sql](ingestion/sql/setup_snowflake.sql)
   and run the script in a Snowsight worksheet as ACCOUNTADMIN. Put the account identifier
   and object names in `.env` (see `.env.example`).
3. `make snowflake-whoami` (checks the key-pair login), then `make snowflake-init`
   (creates the stage, file formats and raw tables).

Then: `make ingest-all`, or `make ingest SOURCE=… START=… END=… CHUNK=…` for one source
and window; `make check-ingestion` to verify. Postgres and the helpdesk API must be running
(`make up api`).

### Known limitations

- **Salesforce may delete a Developer Edition org after 45 days without a login.** Log in
  at least monthly.
- **Postgres holds Olist's final state**, so each order is extracted once, in the window of
  its last update. A live OLTP database would also produce earlier versions; the raw table
  would keep them and staging would pick the latest.
- The usage-log stage replace (empty folder, then upload) isn't atomic like a transaction;
  a re-run converges to the same files.
- A process killed mid-load leaves a `running` row in `LOAD_LOG`; the data is unchanged,
  because the transaction never committed.
- Loads run one after another, so a monthly backfill is dominated by per-statement latency.
- The Snowflake trial ends after 30 days or $400 of usage; after that a card is needed.

## Phase 3: PySpark sessions and daily usage features

### What was built

The usage logs are the one source big enough for Spark: 19,988,753 clickstream events in
1,548 gzip JSON files. A PySpark job turns them into sessions and daily features per
customer, writes Parquet, and the Phase 2 loader puts the Parquet into two Snowflake tables.
Raw events never become a table.

```
@RAW.LANDING / data/landing  usage_logs/dt=<UTC day>/*.jsonl.gz   20M events, stay as files
        │  Spark: sessionize, window by window (incremental)
        ▼
data/spark/usage_sessions/dt=<São Paulo day>/  ──►  RAW.USAGE_SESSIONS          3,365,309 rows
        │  Spark: link devices to customers, rebuilt in full every run
        ▼
data/spark/usage_customer_daily/               ──►  RAW.USAGE_CUSTOMER_DAILY      769,409 rows
```

The usage logs are **generated** (Phase 1), so sessions and features describe the
generator's rules, not real customer behavior. For example, how many sessions get linked to
a customer follows from the generator's login rates.

### How Spark runs

Local mode (`local[*]`): the driver and the executors are threads in one JVM, started by the
Python process. There is no cluster; 20M events fit on a laptop. Java 21 comes from Homebrew
(`brew install openjdk@21`), and PySpark 4.3 is a normal dependency in `pyproject.toml`.

- **Why not a Docker container:** the unit tests need a JVM next to pytest anyway, and
  Docker Desktop on a Mac caps memory and reads mounted files more slowly. Docker comes in
  Phase 5, when the Airflow image will need Java.
- **Why Java 21:** Spark 4.3 supports 17, 21 and 25; 21 has a longer support window than 17,
  and Spark marks early Java 25 builds as deprecated.
- Settings that matter, each explained in [spark/session.py](spark/session.py): the session
  time zone is UTC (otherwise `to_date()` would use the laptop's zone), Parquet timestamps
  are written as `TIMESTAMP_MICROS` (not the legacy INT96), overwriting a partitioned folder
  replaces only the partitions written ("dynamic" mode), and shuffle partitions are sized
  for 10 cores instead of the cluster default of 200.

### Sessions are per device

- A session is one device's events with **no gap longer than 30 minutes**. A gap of exactly
  30:00 continues the session; 30:00.001 starts a new one.
- **Per device, not per person:** a session is continuous activity in one browser or app,
  so someone on a phone and a laptop at once has two sessions. Before a login, the device is
  the only identity there is.
- **Method ("gaps and islands"):** per device, in time order, compare each event with the
  previous one (`LAG`); a gap over 30 minutes marks a session start; the session an event
  belongs to started at the latest start so far (a running `MAX`). Ties are broken by
  `event_id`, so every run gives the same sessions. Gaps are measured between UTC instants,
  so the night Brazil's clocks jumped forward doesn't create a fake hour-long gap.
- Duplicate `event_id`s are dropped first: trackers can deliver the same event twice.
- `session_id` is a hash of (device, session start), so the same session gets the same ID on
  every run and for any window size.
- A login doesn't start a new session; it labels it.

### How logins link sessions to customers

Two levels, kept apart because the first never changes and the second can:

1. **Within a session (never changes):** a session that contains a login belongs to that
   `user_hash`, including the anonymous events before the login (`SESSION_USER_HASH`).
2. **Across a device (can change):** if a device has only ever logged in as one person, all
   its sessions are theirs: the anonymous ones before the first login (backward) and later
   ones without a new login (forward).

The edge rules never guess between two people: a device that logged in as two or more users
keeps only the sessions with their own login; a session with logins by two users stays
unattributed; devices that never log in stay anonymous.

Spark links devices to login hashes *inside* the usage source. Linking those hashes to
emails and `customer_unique_id` *across* sources is dbt's job in Phase 4. Usage arrives in
dbt keyed by the same `sha256(email)` as marketing.

### Which day a session counts toward

**The whole session counts toward the São Paulo day it starts on, and is never split.**

- Splitting at midnight would count one visit as two (Universal Analytics did that; GA4
  stopped). Because a session's events, duration and purchases all go with it, the daily
  table always adds up to the sessions table.
- **São Paulo, not UTC:** it's the business's clock and the clock of Olist order dates, so
  "sessions on the day of the order" line up on one date dimension. UTC midnight is 21:00 in
  São Paulo, in the evening peak: on this data, 17,320 sessions (0.51%) would cross UTC
  midnight, against 7,393 (0.22%) that cross São Paulo midnight.
- The sessions table keeps exact UTC timestamps, so dbt can regroup sessions by any day. The
  daily table is the only place where the choice can't be undone.
- In São Paulo days, the history is `[2016-08-31, 2018-11-01)`. The first day holds only 3
  hours (it has no sessions), and the last ends at 21:00 local.

### Incremental runs and the window edge

Windows are São Paulo days `[start, end)`, run as day, month or "all" chunks like Phase 2. A
run outputs exactly the sessions that **start** in its window
([spark/read_plan.py](spark/read_plan.py)).

- It reads UTC partitions `start` through `end`, inclusive: the window itself (local
  midnight is 02:00 or 03:00 UTC), at least 2 hours before it, and about 21 hours after it.
- **Before:** to tell whether the first event after midnight continues a session from the
  previous evening. If it does, that session belongs to the previous window and is dropped
  here. Thirty minutes of look-back already gives an exact answer.
- **After:** to finish sessions that start before midnight and run past it.
- **Guard:** if a kept session is still active within 30 minutes of the end of the data read,
  the run fails instead of writing a cut-off session. That would take a session of 21+ hours
  (a bot or a bug); the longest session in this data is 87.7 minutes. The end of the history
  is exempt, because the generator itself cut those sessions off.
- Re-running a window replaces exactly its days, locally (dynamic partition overwrite) and in
  Snowflake (window delete + insert). A processed day with no sessions keeps an empty folder,
  so it still counts as processed.
- **In the daily DAG (Phase 5)**, day D needs UTC partition D+1, so it runs one day late.
- **The customer-daily table is rebuilt in full every run**, because a login today can
  reassign a device's anonymous sessions from weeks ago. Its input is the 3.4M sessions, not
  the 20M events. The rebuild refuses to run if the local session history has gaps, so a
  partial local copy can never replace the full table in Snowflake.

### Daily features

One row per São Paulo day per `user_hash`. Only counts that can be added up, so any period
(week, month, lifetime) is a `SUM`. Rolling features such as "sessions in the last 30 days"
depend on a reference date, so dbt computes them in the mart.

| Group | Columns | Why |
|---|---|---|
| Engagement | `sessions`, `active_seconds`, `events`, `devices`¹ | Most customers buy only once, so visits are the main sign that a one-time buyer is still around (churn risk) |
| Funnel | `product_views`, `searches`, `add_to_carts`, `checkouts_started`, `purchases`, `cart_abandon_sessions` | Purchase intent and conversion per customer; abandoned carts are a standard win-back segment |
| Acquisition | `email_sessions`, `paid_sessions` | Marketing engagement per customer, next to the marketing exports |
| Identity | `sessions_logged_in`, `sessions_stitched` | Shows how much activity is known from a login and how much is inferred from the device |

¹ Distinct devices: exact for each day, but not additive across days.

### Snowflake tables

Both are in `RAW`: dbt sees them as sources built outside dbt, like the other raw tables, and
the loader role could already create tables there. Their DDL is in
[raw_tables.sql](ingestion/sql/raw_tables.sql), and Spark's output schema is *derived* from
it ([spark/schemas.py](spark/schemas.py)), so the files can't drift from the contract.

| Table | Grain | Load |
|---|---|---|
| `USAGE_SESSIONS` | one row per session | window delete + insert on `ACTIVITY_DATE` (`_WINDOW_KEY`) |
| `USAGE_CUSTOMER_DAILY` | one row per (`ACTIVITY_DATE`, `USER_HASH`) | full reload |

Both go through Phase 2's `RawLoader.run` unchanged
([ingestion/usage_features.py](ingestion/usage_features.py)). Each file's columns are checked
against the DDL before upload, and row counts come from the Parquet footers. No clustering
keys: loading window by window already stores sessions in date order.

### Traps handled

- **`partitionBy` removes the partition column from the files.** `COPY INTO` reads file
  contents, so the folders are partitioned on a copy of the date (`dt`) and `ACTIVITY_DATE`
  stays inside the files.
- **`collect()` converts timestamps to the laptop's time zone.** Tests and error messages
  format timestamps inside Spark (session zone UTC) instead.
- **Local midnight didn't exist** on the days Brazil's daylight saving began (clocks jumped
  from 00:00 to 01:00). Python's `zoneinfo` then uses the offset before the jump, which
  gives the day's real first instant; a unit test covers both DST switches.
- **Schema inference fails on a folder of empty days**, so Spark reads its own output back
  with the schema derived from the DDL.

### Verification

`make check-usage` ([scripts/check_usage.py](scripts/check_usage.py)) runs on the full data.
Latest run: **all 11 checks passed.**

| Check | Result |
|---|---|
| Every raw event is in exactly one session | `SUM(event_count)` 19,988,753 = distinct raw events 19,988,753 |
| Each real order is in exactly one session | 99,441 order IDs in sessions = 99,441 Olist orders |
| Every login is in a session | 189,908 = 189,908 raw login events |
| Month windows = all history in one window | 0 rows differ, either way |
| Every attributed session belongs to the device's true owner (ground truth: `identity/devices.csv`) | 830,336 of 830,336 (189,085 by their own login, 641,251 through the device) |
| Every device owner found is the true owner | 110,028 of 110,028 devices |
| Daily table adds up to the attributed sessions | sessions 830,336, events 5,116,277, purchases 99,441 |
| One row per day and customer; every `user_hash` is a customer | 769,409 rows, 96,096 customers, 0 unknown hashes |
| Inferred vs planned sessions is explained by long gaps | 3,365,309 − 3,290,754 planned = +74,555; 85,550 gaps of 30–40 minutes |

What the last line means: the generator makes about 1% of within-session gaps 20–40
minutes long, and the ones over 30 minutes split a planned session (85,550 such gaps).
Two planned sessions on one device less than 30 minutes apart merge into one, which
accounts for the remaining difference (about 11,000). 90.5% of sessions on customer
devices are linked to a customer; the rest are on devices that never logged in.

`make check-usage-snowflake` then loads the Spark output into Snowflake in month windows,
counts, loads it again as one window, counts again, and compares both with totals read
from the local Parquet files. Latest run: **all 5 checks passed.**

| Table | After month windows | After one window | Local Parquet |
|---|---|---|---|
| `USAGE_SESSIONS` (rows / events / purchases) | 3,365,309 / 19,988,753 / 99,441 | identical | identical |
| `USAGE_CUSTOMER_DAILY` (rows / events / purchases) | 769,409 / 5,116,277 / 99,441 | identical | identical |

All 30 loads are `succeeded` in `RAW.LOAD_LOG`.

Tests: 51 new unit tests (201 in total) need neither Snowflake nor Docker. The done-when
fixture ([tests/spark/fixture_events.py](tests/spark/fixture_events.py)) has one hand-made
device per edge case: gaps of exactly 30:00 and 30:00.001, sessions crossing São Paulo
midnight and UTC midnight, a login mid-session, backward and forward linking, a shared
device, two people in one session, duplicates and out-of-order lines, one person on two
devices at once, the night daylight saving began, a session at the window edge, a "bot"
that trips the guard, and day windows giving the same rows as one window. Breaking the
30-minute rule on purpose (`>` to `>=`) makes the boundary tests fail. Plus 1 Snowflake
integration test that loads one day twice and checks that timestamps, the order-ID array,
dates, booleans and decimals arrive unchanged.

### Performance and cost

- Spark: the full run (27 month windows plus the daily rebuild) took **86 seconds** on a
  10-core laptop, JVM start-up included, with the JVM peaking at 3.3 GB of memory. Output:
  340 MB of session Parquet and 36 MB of daily Parquet. The local checks take about 3.5
  minutes, because they re-read and re-sessionize all 20M events.
- Snowflake: the two verification runs made 30 loads in 508 seconds. A month of sessions
  took about 10 seconds to load (median); all sessions as one window (791 files, 340 MB)
  took 146 seconds; a full reload of the daily table took about 18 seconds (median).
- Measured: all Phase 3 work on Snowflake (the one-day integration test, run twice, and the
  full verification, which loads everything twice) used **0.279 credits** on `C360_WH`, per
  `WAREHOUSE_METERING_HISTORY` read shortly after the run.
- Cost guards are unchanged from Phase 2 (10-credit monthly monitor, X-Small warehouse,
  60-second auto-suspend, 10-minute statement timeout).

### How to run

```bash
brew install openjdk@21      # once; spark/session.py finds it, or set JAVA_HOME
make spark-usage             # 20M events -> data/spark/ (month windows, then the daily rebuild)
make check-usage             # local checks on the full data
make load-usage              # Parquet -> RAW.USAGE_SESSIONS + RAW.USAGE_CUSTOMER_DAILY
make check-usage-snowflake   # local checks, then load twice and compare with the local files
```

One window: `make spark-usage START=2017-11-01 END=2017-12-01 CHUNK=day`, then
`make load-usage START=2017-11-01 END=2017-12-01`. Dates are São Paulo days. Run
`make snowflake-init` once first to create the two tables.

### Known limitations

- **Backward linking uses logins that happen later.** That's right for describing customers,
  but a model trained to predict the future from these features would see the future; it
  would need features computed as of each date.
- **Generated devices are never shared**, so linking is 100% correct here by construction.
  On real data the shared-device rules would leave some sessions unattributed.
- **No maximum session length.** The guard fails the run on a session of 21+ hours instead
  of cutting it; a production pipeline would also cap sessions (bots).
- **The daily table is rebuilt and reloaded in full** every run. Cheap at 769,409 rows; at
  larger scale, recompute only the days of devices whose owner changed.
- **The local `data/spark/` folder is state:** the daily rebuild reads every session from it.
  In Phase 5 it has to live on a persistent volume.
- Raw files are partitioned by event time, so late-arriving events aren't modeled. Real
  trackers deliver late; the job would then reprocess recent windows.

## Phase 4: dbt — staging, identity resolution, star schema, Customer 360

### What was built

A dbt project ([dbt/](dbt/)) that turns the raw tables into a star schema and one row per
customer. The same models run on two engines: Snowflake (the warehouse) and a local DuckDB
file (development, and CI in Phase 5).

```
RAW (19 source tables)
  │  staging       21 views    one per raw table: rename, cast, convert time zones,
  │                            normalize emails, keep the latest version of each record
  ▼
  │  intermediate   7 models   identity resolution, FX per day, geolocation dedup,
  │                            payment reconciliation, one review per order, ...
  ▼
  │  marts         15 tables   6 dimensions, 8 facts, mart_customer_360
  │  snapshots      1          SCD Type 2 history of CRM contacts
```

| Layer | Models |
|---|---|
| Dimensions | `dim_customers` (96,096), `dim_products` (32,951), `dim_sellers` (3,095), `dim_date` (1,096), `dim_campaigns` (145), `dim_customer_crm_history` (1,000 versions so far) |
| Facts | `fct_orders` (99,441), `fct_order_items` (112,650), `fct_payments` (103,886), `fct_reviews` (99,224), `fct_tickets` (18,681), `fct_usage_daily` (769,409), `fct_marketing_touches` (679,192), `fct_ad_spend_daily` (2,373) |
| 360 | `mart_customer_360` (96,096 customers) |

`dim_campaigns`, `fct_ad_spend_daily` and `dim_customer_crm_history` go beyond the original
model list: ad spend and campaigns are needed for return on ad spend in Power BI (Phase 7),
and the history model makes the snapshot easy to query.

### Two targets, one set of models

dbt sees exactly the same raw tables on both engines, because the DuckDB copy is built by
**the Phase 2 extractors, unchanged**. [ingestion/duckdb_io.py](ingestion/duckdb_io.py) is a
second loader with the same `run(job, extract_fn)` interface as the Snowflake one; only the
last step differs (DuckDB reads the extract files directly instead of `PUT` + `COPY`). The
window replace, the row-count check before `COMMIT` and `LOAD_LOG` are the same.
`make duckdb-raw` rebuilds the local RAW in **10.8 seconds**: 2,352,196 rows in the 17
source tables (the same total Phase 2 verified in Snowflake) plus the 4,134,718 rows of the
two Spark tables.

- **Why:** development and tests cost nothing, and the two engines can be compared row
  for row (below), which caught two bugs that only Snowflake had.
- **Where the SQL differs**, models call small dispatch macros
  ([dbt/macros/cross_db.sql](dbt/macros/cross_db.sql)): reading JSON fields, flattening
  arrays (ticket comments, a session's order IDs), sha256, and time-zone conversion.
  Everything else is SQL both engines share (`QUALIFY`, `TRY_CAST`, `MEDIAN`) or dbt's own
  cross-database macros.
- Things written to behave the same on both: `GREATEST` returns NULL on Snowflake if any
  argument is NULL (DuckDB skips NULLs), so missing dates become a sentinel first;
  `IGNORE NULLS` goes in different places, so the FX carry-forward uses a running `MAX`
  instead; weekday and month names use `CASE`, because the engines name days differently.

### Snowflake access

dbt runs as its own service user, `SVC_C360_DBT` (key pair only), with the role
`C360_TRANSFORMER`: it can read RAW (including tables created later) and create and own its
schemas (`STAGING`, `INTERMEDIATE`, `MARTS`, `SNAPSHOTS`), and nothing else. The loader
can't see what dbt builds and dbt can't write to RAW, so a leaked key exposes one job.
The user's `TIMEZONE` is UTC, like the DuckDB session. Setup is a reviewable script:
[dbt/sql/setup_snowflake_dbt.sql](dbt/sql/setup_snowflake_dbt.sql).

### Conventions

- **Time:** every timestamp in staging and the marts is UTC without a zone (`*_at`), and
  every event also has a São Paulo business date (`*_date`) that joins to `dim_date`, the
  same day rule as Phase 3's sessions. Olist's São Paulo wall-clock times are converted with
  the time-zone database, so the daylight-saving periods Brazil had until 2019 are handled.
  Plain UTC behaves the same on both engines and in BI tools.
- **Latest version wins in staging.** Loads replace by window, so a record that changes
  later lands again in a later window while its old row stays in the earlier one. Staging
  keeps the latest version (`QUALIFY ROW_NUMBER()`); for order items and payments, the rows
  of the order's latest version. Today every record appears once; the rule makes daily
  incremental loads safe.
- **Keys:** surrogate keys are an md5 hash of the natural key
  (`dbt_utils.generate_surrogate_key`): deterministic, identical on both engines, no lookup
  tables. Dates join on the date itself.
- **No `SELECT *` against tables:** every model names its columns.
- **Marts are tables, rebuilt in full** each run; staging and intermediate are views. The
  biggest fact has 769,409 rows, so a full rebuild takes seconds and avoids the
  late-arriving-data bugs of incremental models.

### Identity resolution

[int_customer_identity](dbt/models/intermediate/int_customer_identity.sql) maps every
customer identifier in every source to the person (`customer_unique_id`), one row per
(source, identifier). One rule for all: normalize the email (trim + lowercase), then compare
it, or its sha256, with the spine (`customer_accounts`). The match is exact, not fuzzy:
every source carries an email or its hash, and matching on names would only add false
merges. Unmatched identifiers are kept, so match rates are visible instead of rows silently
disappearing. Facts look people up here, so the rule lives in one place.

| Source | Identifier | Match method | Identifiers |
|---|---|---|---|
| Postgres | `customer_unique_id` | system of record | 96,096 |
| Salesforce | Contact Id → email | exact email | 1,000 |
| Helpdesk | requester email as typed | exact email / after trim + lowercase | 17,447 / 958 |
| Usage | login `user_hash` | sha256 of the email | 96,096 |
| Marketing | `user_hash` | sha256 of the email / unmatched (prospects) | 56,753 / 18,200 |

`make check-identity` ([scripts/check_identity.py](scripts/check_identity.py)) scores this
against the generator's ground truth (`identity/*.csv`, `truth/ticket_labels.csv`), which
never enters the warehouse: a real pipeline has no answer key. Latest run: **14/14 checks
passed.** Precision and recall are 100% for every source; all 958 tickets (5.13%) with
case/space noise in the email matched only after normalizing; all 18,200 prospect hashes
stayed unmatched; dbt's sha256 equals the generator's for all 96,096 people. A singular
test also checks that, for every ticket naming an order, the person found through the email
is the order's customer.

**Honest reading:** 100% is expected, because the generated noise is simple by design. The
check proves the normalization handles it, that nobody is matched to the wrong person, and
that people who aren't customers are kept, not dropped. Real data would add missing and
mistyped emails, which exact matching can't fix.

### Data traps handled

| Trap | Rule | Measured |
|---|---|---|
| Olist `customer_id` is per order | People are `customer_unique_id`; `fct_orders` keeps the address used for each order (Olist's per-order customer record is a natural address history), `dim_customers` the latest | 96,096 people behind 99,441 `customer_id`s; 2,997 repeat buyers |
| Reviews: repeated `review_id`s, several reviews per order | `fct_reviews` keeps every (review, order) pair; order-level metrics use the latest answered review (ties: highest `review_id`) | 547 orders with 2+ reviews, scores differ in 202; 768 orders without a review |
| Several payment rows per order | [int_order_payment_reconciliation](dbt/models/intermediate/int_order_payment_reconciliation.sql): payments vs price + freight, with a status | 98,362 match, 249 card installment interest, 775 paid but never filled, 1 without payments, **54 unexplained (0.05%)**: the test warns on any and fails above 100 |
| Geolocation: many points per zip | Drop points outside Brazil's bounding box, then the median latitude and longitude per zip prefix (no ties, unlike MODE, so both engines agree) | 1,000,163 points → 19,010 zips; 269 customers' zips have no coordinates |
| Most customers order once | Lifecycle uses engagement as well as purchases (below) | 93,099 of 96,096 (96.9%) ordered once |
| Weekend and holiday FX rates | Carry the last ECB rate forward, at most 7 days (the longest real gap is 5) | 243 of 798 days carried forward; every order has a USD rate |
| Late delivery | Delivered on a later São Paulo day than the date-only estimate (the ticket generator's rule) | 6,535 late orders, the same count as Phase 1 |

### SCD Type 2: CRM history

[snap_salesforce_contacts](dbt/snapshots/snap_salesforce_contacts.yml) keeps every version
of each CRM contact: timestamp strategy on `SystemModstamp` (Salesforce moves it on every
change, and it becomes the version's `valid_from`), and a contact deleted in Salesforce gets
its current row closed. Salesforce is reloaded in full, so RAW holds only the current state;
the snapshot is the only place earlier tiers survive, and its history starts at the first
run. [dim_customer_crm_history](dbt/models/marts/core/dim_customer_crm_history.sql) answers
"which tier was this customer in on date X?".

The snapshot reads the **raw** table (Id, SystemModstamp, the original JSON), not the
staging view, as dbt recommends. It first read staging, and the parity check (below) found
a timestamp that Snowflake parsed as NULL in staging: in a snapshot, such a bug is frozen
into history. Now the history model parses the stored JSON, so a fix there repairs every
version. A pytest ([tests/dbt/test_snapshot.py](tests/dbt/test_snapshot.py)) runs dbt on a
throwaway DuckDB file: a promoted contact keeps both versions with `valid_to` at
Salesforce's change time, a deleted contact is closed, and a run with no change adds
nothing.

### Customer 360 mart

[mart_customer_360](dbt/models/marts/mart_customer_360.sql): one row per customer with
identity, profile, CRM tier, orders and revenue (BRL and USD), reviews, support tickets,
usage over the last 30 and 90 days, email engagement, and a lifecycle stage.

- **As of a fixed date.** The data is historical, so the real current date would make every
  customer look churned. The default is the day after the last order (2018-10-18); any date
  can be passed (`--vars '{as_of_date: "2018-06-01"}'`), and activity on or after it is
  ignored. Orders effectively stop at the end of August 2018 (16 in September, 4 in
  October), an artifact of the Kaggle dataset.
- **Lifecycle stage**, because 96.9% of customers ordered once and recency of purchase alone
  would call nearly everyone churned. In order: `new` (one order, in the last 90 days),
  `active_repeat` (2+ orders, the latest in the last 180 days; repeat buyers' median gap is
  28 days, the 75th percentile 120), `engaged` (a visit or email click in the last 90 days),
  `at_risk` (last order, visit or click 90-365 days ago), `churned` (nothing for over a year).

| Stage | Customers | Share |
|---|---|---|
| at_risk | 54,002 | 56.2% |
| churned | 17,646 | 18.4% |
| engaged | 14,485 | 15.1% |
| new | 8,991 | 9.4% |
| active_repeat | 972 | 1.0% |

**This distribution reflects the generator, not real behavior:** generated browsing runs
from 30 days before a customer's first order to 90 days after their last, then stops; after
that only email clicks show engagement. Revenue totals are real: 15,739,137.01 BRL
(4,688,597.59 USD at each purchase day's rate) from orders that weren't canceled or
unavailable.

### Two ways to credit a channel

`fct_orders.purchase_channel` is the channel of the visit in which the order was placed (its
landing utm tags): 80,262 direct, 9,512 paid search, 6,410 paid social, 3,232 display and 25
email. The email platform's own attribution (last click within 7 days) credits 3,232 orders
to email. Both are right; they answer different questions. The generator opens a separate
session for each email click, and the purchase happens later in a checkout session that
arrives directly or from an ad, which is how last-session and last-click models disagree on
real sites too.

### Tests

- **233 data tests:** unique/not_null keys, relationships from every fact to its
  dimensions, accepted values, composite grains, source uniqueness for the snapshot key, and
  5 singular tests ([dbt/tests/](dbt/tests/)): payment reconciliation; marts reconcile with
  RAW (orders, people, items, payments in BRL, reviews, tickets, email events, usage days);
  each ticket's order belongs to its requester; the 360 mart's totals equal the facts'
  (customers, orders, revenue, sessions, tickets).
- **6 dbt unit tests** on hand-written rows, for the logic that's easy to get subtly wrong:
  identity matching, FX carry-forward, geolocation dedup, which review counts, reconciliation
  status, lifecycle stage. Breaking the email rule on purpose (matching the email as typed)
  makes the identity test fail.
- `TRY_` casts return NULL instead of failing, so every parsed timestamp has a `not_null`
  test; that is what catches a format an engine can't read.
- **pytest:** 16 new unit tests (217 in total) for the DuckDB loader (type mapping, window
  replace, re-run safety, rollback on a count mismatch) and the dbt key pair; 1 dbt test
  (`make test-dbt`, the snapshot scenario above). The 18 Postgres integration tests still
  pass.

### Verification

| Check | Result |
|---|---|
| `make dbt-build-duckdb` | 282 passed, 1 warning (the 54 unexplained payment mismatches), 0 errors: 43 models, 1 snapshot, 233 data tests, 6 unit tests |
| `make dbt-build-snowflake` | identical: 282 passed, 1 warning, 0 errors |
| Re-run on Snowflake | 282 passed; the snapshot added 0 rows (still 1,000, all current) |
| `make check-identity` | 14/14 passed (above) |
| `make check-dbt-parity` | **43/43 models identical** on DuckDB and Snowflake |

[scripts/check_dbt_parity.py](scripts/check_dbt_parity.py) fingerprints every model in each
engine, column by column: non-null counts, sums of numbers, counts of TRUE, min/max and the
sum of epoch seconds of every date and timestamp (any shifted row changes it, e.g. a
time-zone conversion that differs), and distinct counts and total length of text: 1,387
measures over 43 models. Load metadata (`_loaded_at`) is skipped.

### Traps found by running on Snowflake

- **Quoted names are case-sensitive in Snowflake.** The ad-spend export has a column called
  `date`, a keyword, so it must be quoted. Snowflake stores unquoted names in upper case, so
  `"date"` doesn't exist there and `"DATE"` does; DuckDB ignores case even in quotes, so the
  local build couldn't catch it. The first Snowflake build failed on that one model.
- **Snowflake silently couldn't parse Salesforce timestamps.** Salesforce writes offsets as
  `+0000` (no colon). DuckDB reads them; Snowflake's automatic format returned NULL for all
  1,000 contacts, with no error. No mart used those columns, so every test passed; the
  parity check found it. The parsing macro now falls back to explicit formats, the columns
  have `not_null` tests, and the snapshot reads raw data (above).

### Other changes

- The helpdesk API's Docker image installed every project dependency, so adding dbt forced
  a slow rebuild of an image that already carried Spark. It now installs only its own group
  (`fastapi`, `uvicorn`, versions from the same `uv.lock`): the rebuild took 26 seconds,
  and the image is 329 MB.

### Performance and cost

- DuckDB: `make duckdb-raw` 10.8 seconds; `dbt build` (283 nodes, 4 threads) 5.0 seconds.
- Snowflake: `dbt build` took 36.8 seconds the first time and 33.8 seconds on the re-run,
  on the X-Small warehouse with 4 threads.
- Measured: all Phase 4 work on Snowflake (three `dbt build` runs, the first stopping at
  one model, two parity checks and a few small queries) used **0.189 credits** on
  `C360_WH`, per `WAREHOUSE_METERING_HISTORY` read shortly after the run. Phases 2-4
  together: 1.831 credits.

### How to run

One-time Snowflake setup for dbt: `make snowflake-keygen-dbt` (creates the key pair and
prints the `ALTER USER` line), paste the line into
[dbt/sql/setup_snowflake_dbt.sql](dbt/sql/setup_snowflake_dbt.sql), and run the whole
script in a Snowsight worksheet as ACCOUNTADMIN (select all, then run; the ▶ button alone
runs only the statement under the cursor).

```bash
make up api                 # Postgres + helpdesk API (the DuckDB build reads them)
make duckdb-raw             # RAW in data/duckdb/ from the sources (needs make spark-usage first)
make dbt-build-duckdb       # all models, the snapshot, every test, locally
make check-identity         # identity resolution vs the generator's ground truth
make test-dbt               # the snapshot scenario (pytest)
make dbt-build-snowflake    # the same on Snowflake (uses credits)
make check-dbt-parity       # every model identical on both engines
make dbt-docs               # the dbt docs site on :8080
```

One model and what depends on it: `make dbt-build-duckdb SELECT=fct_orders+`.

### Known limitations

- **Identity matching is exact.** It's complete here because generated noise is limited to
  case and spaces; real sources would also have missing or mistyped emails.
- **CRM history starts at the first snapshot run**, and changes between two runs collapse
  into one version (a daily snapshot sees at most one change per day).
- **Ticket status is as of the last load**, not as of the mart's as-of date: the helpdesk API
  returns only the current state.
- **The lifecycle distribution describes the generator** (browsing stops 90 days after the
  last order), not real customers.
- **dbt unit tests can't mock the raw JSON columns on both engines** (a string isn't parsed
  into a VARIANT on Snowflake), so staging's JSON parsing is covered by not_null tests on
  the real data and by the parity check instead.
- Marts are rebuilt in full every run; at a larger scale, the big facts would become
  incremental models.

## Phase 5: Airflow and CI

### What was built

- **Airflow 3.4 in Docker** ([airflow/](airflow/), profile `airflow` in
  [docker-compose.yml](docker-compose.yml)): its own metadata Postgres, a scheduler
  (LocalExecutor), the API server and UI on `localhost:8081`, and a DAG processor.
- **One DAG file, two DAGs** ([airflow/dags/c360_daily.py](airflow/dags/c360_daily.py)):
  `c360_daily` loads Snowflake and builds dbt there; `c360_daily_local` runs the same
  extractors and models on the local DuckDB file. Like a dev and a prod deployment of the
  same code, they keep separate run histories, so a day backfilled locally never counts as
  done in Snowflake.
- **Slack alerts** when a task fails after its retries.
- **GitHub Actions CI** ([.github/workflows/ci.yml](.github/workflows/ci.yml)) on every pull
  request and push to `main`: lint and unit tests; the whole pipeline on a committed 1%
  sample of Olist, ending in `dbt build` on DuckDB; the Airflow image built and the DAG
  tests run inside it.

```
ingest_postgres ──┐
ingest_helpdesk ──┤
ingest_marketing ─┤
ingest_fx ────────┼──► dbt: 19 freshness checks, 44 model/snapshot builds, 31 tests
ingest_salesforce ┤
ingest_usage_logs ┤    (Snowflake only: raw files to the stage)
wait_for_usage_partitions ──► spark_usage ──► load_usage_features ┘
```

`c360_daily` has 103 tasks and `c360_daily_local` 102 (DuckDB has no stage, so no
`ingest_usage_logs`).

### How Airflow runs the pipeline

- **Two Python environments in one image** ([airflow/Dockerfile](airflow/Dockerfile)).
  Airflow and Cosmos live in Airflow's own environment; the pipeline (ingestion, Spark,
  dbt) lives in a second one, `/opt/c360-venv`, built from `uv.lock`. Tasks run the
  project's existing command-line tools with that environment, and Cosmos calls its `dbt`.
  - *Why:* dbt and Airflow pin some of the same libraries to different versions, a known
    source of conflicts when they share an environment. This way the tasks run exactly the
    versions the tests and `make` use, and the pipeline code never imports Airflow.
- **The code is mounted, not copied:** the repo read-only, `data/` read-write (Spark output
  and the DuckDB file), `~/.snowflake` read-only for the encrypted keys. Editing a DAG or
  the pipeline needs no rebuild; only a change to `uv.lock` does. The image also has Java 21
  for Spark, which runs in local mode inside the scheduler container (3 GB driver).
- **Airflow's metadata database is its own container**, not the Olist Postgres: that one
  plays a source system, and a source system shouldn't hold the orchestrator's state.
- **No new Snowflake objects:** ingestion signs in as `SVC_C360_LOADER` and dbt as
  `SVC_C360_DBT`, as before.

### One run = one business day

- **Schedule:** midnight in São Paulo, with data intervals
  (`CronDataIntervalTimetable("0 0 * * *", timezone="America/Sao_Paulo")`). The run for day
  D covers [D 00:00, D+1 00:00) São Paulo time. São Paulo is the business's clock: Olist's
  timestamps, `dim_date` and Phase 3's session day rule all use it. The interval is set
  explicitly because Airflow 3's default cron timetable no longer creates data intervals.
- **Each task reads D in its source's own clock**, which the command-line tools already
  did: Postgres and Spark take São Paulo days, the helpdesk, marketing, FX and raw usage
  logs take UTC days.
- **Daylight saving time:** on the days Brazil's DST began, local midnight didn't exist
  (clocks jumped to 01:00), and the interval starts at 01:00. The business day is taken
  as the São Paulo date of the interval's start, so it's right either way. Tests cover the
  23-hour day (2017-10-15) and the 25-hour day (2018-02-17).
- **The data is historical** (2016-09 to 2018-10): `end_date` is the last simulated day and
  catchup is off, so the scheduler never starts a run by itself. Runs come from backfills
  (`make airflow-backfill`) or manual triggers. Both DAGs are paused when created.

### dbt as Airflow tasks (Cosmos)

[Astronomer Cosmos](https://github.com/astronomer/astronomer-cosmos) turns the dbt project
into Airflow tasks:

- **One task per model or snapshot, running `dbt build --select <model>`:** the model, then
  its own tests, so a failing test stops the models that depend on it, as in a plain
  `dbt build`. A failed model can be retried alone, and the UI shows which one failed.
- **Tests with two parents get their own task** (27 relationship tests and 3 singular
  tests), after both parents. Otherwise a relationship test would run inside one model's
  task before the other model was rebuilt. The snapshot's source uniqueness test is the
  31st test task.
- **One freshness task per source table**, upstream of the staging model that reads it, so
  a stale source stops only the models that use it.
- **No `dbt deps` at run time:** the packages are installed once (`make dbt-deps`, pinned in
  `package-lock.yml`), not fetched from the network by every task.
- **The 360 mart's as-of date stays data-driven** (Phase 4's default, the day after the last
  order). The marts are rebuilt in full, so backfilling an old day must not roll them back
  to that day.

### Making reruns and backfills safe

- **Every task is idempotent:** loads replace their window, reference tables reload in
  full, Spark overwrites the day's partitions, dbt rebuilds the marts, and the snapshot adds
  no version when nothing changed. Re-running any day gives the same tables (verified below).
- **One day at a time:** `max_active_runs=1`, and backfills are created with
  `--max-active-runs 1`. The usage daily table and the marts are rebuilt from everything
  loaded so far, and DuckDB allows one writer.
- **One writer on DuckDB:** every local task that writes to the DuckDB file takes the single
  slot of the `duckdb` pool.
- **Retries and time limits:** every task retries twice, five minutes apart, and every task
  has a 30-minute `execution_timeout`, so a stuck query can't keep the warehouse running.
- **Waiting for late data:** sessions for São Paulo day D need raw files for UTC days D and
  D+1. `wait_for_usage_partitions` checks for them (`python -m spark.read_plan`) in
  reschedule mode, so it holds no worker slot while waiting. In this simulation the files
  are always there. Exit code 3 means "not delivered yet, check again later"; any other
  failure (a crash, bad arguments) fails the task at once instead of polling for a day.

### Source freshness from the load log

Freshness used to be the newest `_loaded_at` in each raw table. With daily loads that's
wrong: many windows are legitimately empty (no FX rates on weekends, a day without reviews),
an empty load inserts no rows, and the table looked stale although its load had run and
succeeded. Every source now uses `loaded_at_query` with
[last_successful_load](dbt/macros/last_successful_load.sql): the last successful load of
that table in `RAW.LOAD_LOG`, which records every load, including empty ones.

### Alerts

A task-level failure callback sends a Slack message through an incoming webhook
(`SlackWebhookNotifier` from Airflow's Slack provider). It fires only after the last retry
fails, so transient errors don't page anyone, and the message names the DAG, the task and
the business day, with a link to the log. The webhook URL lives in `.env`
(`SLACK_WEBHOOK_URL`); without it, no callback is attached.

### CI

| Job | What it runs |
|---|---|
| `lint-test` | ruff, the unit tests, the dbt snapshot scenario |
| `dbt-duckdb` | [scripts/ci_build.sh](scripts/ci_build.sh) (same as `make ci-build`): generators on the Olist sample, Postgres load, the helpdesk API, Spark, RAW in DuckDB, `dbt build`, identity check against the generator's ground truth |
| `airflow-dag` | builds the Airflow image (layers cached between runs) and runs the DAG tests inside it |

- **The Olist sample** ([tests/fixtures/olist_sample/](tests/fixtures/olist_sample/), 1.1 MB):
  customers whose `sha256(customer_unique_id)` falls in the first 1%, all their orders
  (950), those orders' items, payments and reviews, the products and sellers they
  reference, and up to 5 geolocation rows per zip prefix. Every reference resolves inside
  the sample, and each record is copied byte for byte
  ([scripts/make_ci_sample.py](scripts/make_ci_sample.py)). Olist's license (CC BY-NC-SA
  4.0) allows sharing a subset with attribution; the folder's README carries it.
- **No secrets in CI**, so it also runs on pull requests from forks. The one source that
  needs credentials is Salesforce, so CI uses a stand-in
  ([ingestion/salesforce_standin.py](ingestion/salesforce_standin.py)): it answers the two
  calls ingestion makes to the org (`describe` and the SOQL query) from the generated
  contacts file, shaped as the real org returns them (same field mapping as the seeding
  script, the org's state names, stable IDs and timestamps). Everything after the client
  is the real extractor and loader. FX rates come from the public Frankfurter API, which
  needs no key.
- **Same tests at fixture scale:** the sample runs every model and every test of the full
  build. None were loosened for the small data.

### Traps found while building

- **A backfill ignores the DAG's `max_active_runs`.** In Airflow 3, a backfill has its own
  limit (default 10), so the first idempotency check ran three days at the same time. The
  backfill command now passes `--max-active-runs 1`.
- **One backfill per DAG at a time, and "done" comes late.** Airflow marks a backfill
  complete about half a minute after its last run ends (28 seconds, measured), and refuses a
  new one until then. The idempotency check retries for up to 5 minutes.
- **A paused DAG's backfill runs stay queued.** Airflow 3 doesn't start them, with no error.
  `make airflow-backfill` unpauses the DAG first; with `end_date` in the past and catchup
  off, that starts nothing else.
- **Backfill dates are logical dates.** A run's logical date is São Paulo midnight, 02:00 or
  03:00 UTC, so `--to-date 2017-10-16` would leave out 2017-10-16. The make target passes
  00:00 UTC on the first day to 12:00 UTC on the last, which covers exactly those days
  whatever the DST offset.
- **No Fernet key means one key per container.** Airflow encrypts stored variables and
  connections with a Fernet key; with none configured, each container generated its own at
  start, so the scheduler couldn't read the parse cache that the DAG processor had stored
  (`Can't decrypt _val`). All containers now share `AIRFLOW_FERNET_KEY` from `.env`.
- **Alert links used the container's port.** The first drill alert linked to
  `localhost:8080`, the API server's port inside Docker; the UI is on `localhost:8081`.
  `AIRFLOW__API__BASE_URL` now tells Airflow its public address.
- **Small samples have days without events.** The 1% sample had 26 days with no usage
  events, so the generator wrote no folder for them, and Spark and the stage loader read a
  missing folder as "not delivered yet". The generator now writes an empty folder for every
  day, as a daily export would.
- **`dbt deps` deletes and reinstalls `dbt_packages/`.** Running it while an Airflow task
  was using the packages failed that task (the retry passed). The CI script now runs it only
  when the packages are missing, and writes dbt's artifacts under `data/ci/`.
- **A Phase 2 bug that only a clean machine could find.** The first CI run failed with
  `relation "orders" does not exist`. The extract for order items and payments joined
  `olist.order_items` to a bare `orders`. Postgres looks up bare table names in a schema
  named after the login role first, and the local role happens to be called `olist`, so
  every local run worked by coincidence. CI logs in as `c360`. Every table in the extract
  queries now has its schema, and a unit test fails if any query names a table without one.

### Verification

| Check | Result |
|---|---|
| `make check-backfill` on `c360_daily_local`, business days 2017-10-14 to 2017-10-16 (around the São Paulo DST start) | 6 of 6 runs succeeded, one day at a time. **35 of 35 tables identical** before, after the first backfill and after the second: every RAW table except `LOAD_LOG`, every mart and the CRM snapshot, compared on 1,126 measures |
| Failure drill (local) | Postgres stopped, one day backfilled: `ingest_postgres` failed three times (first try plus two retries, 5 minutes apart), then **exactly one alert** was posted, with the right text; the 94 dbt tasks never started. Postgres restarted and the task cleared: the run finished with 102 of 102 tasks succeeded, and no second alert |
| `make airflow-test` | 22 passed (inside the Airflow image) |
| `make ci-build` | `dbt build` 283 passed, 0 warnings, 0 errors; identity check 14 of 14 |
| pytest | 244 unit tests and the dbt snapshot scenario passed |
| GitHub Actions, on the Phase 5 pull request | All 3 jobs passed: lint and unit tests; the full pipeline on the 1% sample (`dbt build` 283 passed, 0 warnings; identity check 14 of 14); the DAG tests inside the Airflow image. The first two runs failed: an action version that doesn't exist, then the Phase 2 bug in the traps above |

[scripts/check_backfill.py](scripts/check_backfill.py) takes the Phase 4 parity fingerprints
(counts, sums, min/max, distinct counts per column) of every table, backfills the days
through the running scheduler, fingerprints again, backfills again, and compares all three.
Load metadata (`_loaded_at`, `_load_id`) is skipped, since it records when a row was loaded.

The drill's alert went to a small local server standing in for the Slack webhook, so it
proves the whole path from the failed task to the HTTP request with the alert text; it
doesn't prove delivery into a real Slack workspace.

**Not verified yet:** the Snowflake DAG (`c360_daily`), and alert delivery into a real Slack
workspace.

### Performance and cost

- **One business day on the local DAG took 5.7 to 6.2 minutes** (6 runs). Most of it is the
  94 dbt tasks running one at a time through the DuckDB pool, each starting dbt and parsing
  the project (median 2.4 seconds per task, first single run); in that run ingestion took
  about 17 seconds and Spark 33 seconds.
- **`make ci-build` took 55.9 seconds** locally on a 10-core laptop: generators 3 seconds,
  Spark 44 seconds, RAW in DuckDB 1 second, `dbt build` 5 seconds.
- **CI on GitHub's hosted runners took 2 minutes 39 seconds** from start to finish, the
  three jobs running in parallel: lint and unit tests 1:33, the pipeline job 2:13 (the
  pipeline itself 97 seconds), the Airflow DAG job 2:32 with the image layers cached. The
  first image build, with an empty cache, made that job take 4:50.
- **Airflow image:** this project's layers add 1.4 GB to the official 3.3 GB image (the
  project venv 1.13 GB, Java 0.21 GB, uv and Cosmos the rest); `docker images` reports
  5.4 GB in total. The six containers use about 1.3 GB of memory when idle, and Spark's
  driver is allowed up to 3 GB while it runs.
- **Snowflake credits:** not measured yet (the Snowflake DAG hasn't run).

### How to run

One-time: `make airflow-build` (the image, a few minutes the first time). For Slack alerts,
create an incoming webhook in a Slack workspace and put its URL in `.env` as
`SLACK_WEBHOOK_URL`.

```bash
make airflow-up                       # Airflow + Postgres + the helpdesk API; UI on :8081
make airflow-test                     # DAG tests inside the Airflow image
make airflow-backfill START=2017-10-14 END=2017-10-16              # local DuckDB DAG
make airflow-backfill DAG=c360_daily START=2018-02-16 END=2018-02-17  # Snowflake (credits)
make airflow-runs DAG=c360_daily      # runs and their states
make check-backfill START=2017-10-14 END=2017-10-16   # backfill twice, compare every table
make ci-build                         # what CI runs, locally (writes under data/ci/)
make airflow-down                     # stop Airflow, keep the sources running
```

If another local service already uses port 5432 or 8000, set `POSTGRES_PORT` and
`HELPDESK_PORT` (and `HELPDESK_API_URL`) in `.env`; only the laptop side changes, since
Airflow reaches both over the Docker network.

The local DAG needs RAW in DuckDB first (`make duckdb-raw`, Phase 4) and the Spark output
for the days before the backfill (`make spark-usage`, Phase 3): the usage daily table is
rebuilt from the whole local session history.

### Known limitations

- **One machine.** LocalExecutor runs tasks inside the scheduler container, and Spark runs
  there in local mode. A larger setup would use the Celery or Kubernetes executor and a
  Spark cluster; the DAG wouldn't change.
- **Raw usage logs are on the laptop's disk**, mounted into Airflow. In production they
  would arrive in object storage or the Snowflake stage, and the sensor would check there.
- **A backfill of N days rebuilds the marts N times.** That's cheap here (seconds per
  build), but on Snowflake each day costs a full dbt build; for long backfills, loading all
  days first and building once would be cheaper.
- **CI never touches Snowflake or Salesforce.** The stand-in doesn't exercise Salesforce
  authentication or the API itself, and Snowflake-only SQL problems (like the two in
  Phase 4) are caught by the parity check, which runs by hand.
- **Each dbt task parses the project again** (about 2 seconds), and on Snowflake each one
  opens its own session. One `dbt build` would be faster; one task per model buys
  per-model retries and visibility.

## Repo layout

```
generators/          identity spine, crm, tickets, marketing, usage logs, pipeline, manifest
sources/postgres/    schema.sql + COPY loader
sources/helpdesk_api FastAPI app, keyset pagination, Dockerfile
sources/salesforce/  seed_contacts.py: upsert the generated contacts into the org
ingestion/           snowflake_io.py (the load pattern), one module per source, cli.py
ingestion/sql/       setup_snowflake.sql (account setup), raw_tables.sql (the raw contract)
ingestion/duckdb_io  the DuckDB loader: same extractors, local RAW for dbt (Phase 4)
airflow/             Dockerfile, dags/c360_daily.py (both DAGs), tests/ (run inside the image)
.github/workflows/   ci.yml: lint + tests, pipeline on the Olist sample, Airflow DAG tests
dbt/                 models/{staging,intermediate,marts}, snapshots/, tests/ (singular),
                     macros/ (cross-database), sql/setup_snowflake_dbt.sql, profiles.yml
spark/               session.py (Spark settings), read_plan.py (windows), sessionize.py,
                     stitch.py (identity + daily features), schemas.py, job.py (CLI)
scripts/             validate_sources.py, check_determinism.py, snowflake_keygen.py,
                     check_ingestion.py, check_usage.py, check_identity.py, check_dbt_parity.py,
                     check_backfill.py, make_ci_sample.py, ci_build.sh (Phase 5)
tests/               unit tests + fixtures/olist and spark/fixture_events.py (hand-made
                     edge cases), fixtures/olist_sample (the 1% sample CI runs on),
                     Postgres and Snowflake integration tests, dbt/ (snapshot)
data/                (gitignored) olist/ inputs, generated/, landing/, spark/ (Phase 3 output),
                     duckdb/ (Phase 4 local warehouse), ci/ (make ci-build)
```
