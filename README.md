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
| 2. Ingestion into Snowflake `raw` | Not started |
| 3. PySpark sessionization of usage logs | Not started |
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

## Repo layout

```
generators/          identity spine, crm, tickets, marketing, usage logs, pipeline, manifest
sources/postgres/    schema.sql + COPY loader
sources/helpdesk_api FastAPI app, keyset pagination, Dockerfile
scripts/             validate_sources.py, check_determinism.py
tests/               unit tests + fixtures/olist (hand-made edge cases), Postgres integration tests
data/                (gitignored) olist/ inputs, generated/, landing/
```
