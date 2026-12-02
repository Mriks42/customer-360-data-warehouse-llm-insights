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
| 4. dbt: staging, identity resolution, star schema, Customer 360 mart | Not started |
| 5. Airflow + CI | Not started |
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

## Repo layout

```
generators/          identity spine, crm, tickets, marketing, usage logs, pipeline, manifest
sources/postgres/    schema.sql + COPY loader
sources/helpdesk_api FastAPI app, keyset pagination, Dockerfile
sources/salesforce/  seed_contacts.py: upsert the generated contacts into the org
ingestion/           snowflake_io.py (the load pattern), one module per source, cli.py
ingestion/sql/       setup_snowflake.sql (account setup), raw_tables.sql (the raw contract)
spark/               session.py (Spark settings), read_plan.py (windows), sessionize.py,
                     stitch.py (identity + daily features), schemas.py, job.py (CLI)
scripts/             validate_sources.py, check_determinism.py, snowflake_keygen.py,
                     check_ingestion.py, check_usage.py
tests/               unit tests + fixtures/olist and spark/fixture_events.py (hand-made
                     edge cases), Postgres and Snowflake integration tests
data/                (gitignored) olist/ inputs, generated/, landing/, spark/ (Phase 3 output)
```
