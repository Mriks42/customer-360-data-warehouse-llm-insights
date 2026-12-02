# Customer 360 Data Warehouse with LLM Insights

## What this project is

A portfolio project for data engineering roles. It builds a Customer 360 warehouse that combines
five sources (an operational database, a CRM, support tickets, product usage logs, marketing data)
into one view per customer, then adds an LLM layer for unstructured text and natural-language queries.

The owner (Mriganko) must be able to explain every design decision in interviews. Favor clear,
well-explained, tested code over clever code. When you make a non-obvious choice, say why.

## Tech stack and the job of each tool

Every tool has one clear job. Do not add tools that aren't listed here without asking first.

| Tool | Job |
|---|---|
| PostgreSQL | The online store's operational database (OLTP). Holds the Olist orders, customers, items, payments, products, sellers. Runs in Docker. |
| Salesforce (Developer Edition) | CRM. Holds Contacts for the top ~1,000 customers by spend (tier, account owner). Ingested via REST API (`simple_salesforce`). Storage limit is 5 MB (~2,500 records), so keep it small. |
| Mock helpdesk API (FastAPI) | Support tickets for all customers, served as a paginated REST API with an `updated_since` cursor. Simulates a SaaS helpdesk. |
| Marketing exports | Marketing data: campaigns, email sends/opens/clicks, ad spend by channel and day. Generated as daily CSV exports dropped into the landing zone, like files exported from ad and email platforms. |
| Snowflake internal stage | Landing zone for files: raw usage logs, marketing exports, Spark output (Parquet). Files are uploaded with `PUT` and loaded with `COPY INTO`. Replaces a separate object store (GCS/S3), so there is only one cloud account. |
| Python | Data generators, API ingestion, loaders, exchange-rate API (BRL to USD, e.g. Frankfurter/ECB rates). |
| PySpark | Product usage logs only: tens of millions of clickstream events, sessionized and aggregated into daily usage features. This is the one source big enough to justify Spark. Run in local mode. |
| Snowflake | Central warehouse. Every source lands here in a `raw` schema. Snowflake micro-partitions tables automatically; add a clustering key only if a table is large and query profiles show poor pruning. |
| dbt | Staging per source, identity resolution, star schema, Customer 360 mart, tests, snapshots, docs. Primary target Snowflake (`dbt-snowflake`); secondary target DuckDB for local dev and CI. |
| Airflow | Orchestration. One daily DAG (ingest, Spark job, dbt build, LLM enrichment). Must support backfills. Use Astronomer Cosmos to render dbt models as tasks. |
| OpenAI API | Summarize support tickets; tag sentiment and complaint topic on reviews and tickets; write per-customer insight summaries back to Snowflake. Text-to-SQL over the marts. |
| Power BI | Executive dashboard (revenue, cohorts, marketing return on spend). Owner is on a Mac, so this is built in a Windows VM. Just make sure the marts are BI-ready. |
| Tableau | Customer analytics explorer (segments, churn risk, ticket themes), published to Tableau Public from an extract. |

## Data sources and identity rules

The real data is the Olist Brazilian E-Commerce dataset from Kaggle (9 CSVs). All other sources are
**generated**, tied to real Olist events, with a fixed random seed so everything is reproducible.

Each source uses a different customer identifier on purpose. Resolving them is the core of the project.

| Source | Customer identifier |
|---|---|
| Postgres | `customer_unique_id` (plus a generated deterministic email per customer) |
| Salesforce | `Contact.Email` |
| Helpdesk API | requester email |
| Usage logs | anonymous `device_id`; `login` events carry `sha256(lower(email))` |
| Marketing exports | `sha256(lower(email))` |

Generation rules:
- **Support tickets:** create a ticket when an order was delivered after its estimated date, or got a review score of 2 or lower, plus a small random baseline. Start with templated text; LLM-generated text is optional and must be cached.
- **Usage logs:** sessions leading up to each real purchase plus random browsing sessions. Scale is configurable (default target: 20M+ events). Write as JSON lines, partitioned by date.
- **Marketing:** campaigns, sends, opens, clicks, attributed orders, daily ad spend per channel.
- Generated data goes in `data/` (gitignored), never committed.

## Known data traps (handle these explicitly and document them)

- Olist `customer_id` is per order. The real person is `customer_unique_id`. Keying customers on `customer_id` overcounts customers and undercounts repeat buyers.
- Some `review_id`s are duplicated, and some orders have multiple reviews.
- Some orders have several payment rows (e.g. voucher + card). Add a reconciliation test: payments vs. item price + freight.
- The geolocation table has many rows per zip prefix. Define a dedup rule.
- Most customers order only once. Segmentation and churn logic must account for that.

## Repo layout

```
customer-360-data-warehouse-llm-insights/
├── generators/        # synthetic tickets, usage logs, marketing data
├── sources/
│   ├── postgres/      # schema + Olist loader
│   └── helpdesk_api/  # mock FastAPI helpdesk
├── ingestion/         # Postgres, Salesforce, helpdesk, staged files, FX API -> Snowflake
├── spark/             # PySpark usage-log jobs
├── dbt/               # staging/, intermediate/, marts/, snapshots/, tests/
├── airflow/dags/
├── enrichment/        # LLM tagging, summaries, evals
├── text_to_sql/
├── docker-compose.yml
├── .env.example
└── .github/workflows/
```

## Build phases (do one at a time; each has a "done when")

1. **Sources.** Postgres in Docker with Olist loaded; generators for tickets, usage logs, marketing; mock helpdesk API. *Done when* every source can be regenerated from scratch with one command and identity keys line up.
2. **Ingestion.** Each source lands in the Snowflake `raw` schema. Incremental and idempotent: re-running a load never creates duplicates (keep a load-log table). *Done when* running any load twice gives identical row counts.
3. **PySpark.** Raw usage logs to sessions and daily per-customer usage features, written as Parquet, uploaded to the Snowflake stage and loaded into tables. Raw events stay as files; only sessions and daily aggregates become Snowflake tables. *Done when* a unit test on a small fixture checks sessionization edge cases (gaps, midnight crossover, logins mid-session).
4. **dbt.** Staging, identity resolution (`int_customer_identity`), star schema (`dim_customers`, `dim_products`, `dim_sellers`, `dim_date`, `fct_orders`, `fct_order_items`, `fct_payments`, `fct_reviews`, `fct_tickets`, `fct_usage_daily`, `fct_marketing_touches`), SCD Type 2 snapshot on customer attributes, `mart_customer_360`. Tests on keys, relationships, accepted values, source freshness. *Done when* `dbt build` passes on Snowflake and DuckDB.
5. **Airflow and CI.** Daily DAG with backfills and Slack alert on failure; GitHub Actions runs `dbt build` on DuckDB for every PR.
6. **LLM layer.** Ticket summaries, sentiment/topic tags, customer insights, all incremental and cached by ID. Evaluate sentiment against Olist's 1-5 star ratings and report agreement plus examples of disagreement.
7. **Outputs.** BI-ready marts for Power BI and Tableau; text-to-SQL app evaluated on a fixed question set with known answers.

## Conventions

- Python 3.11+. Format and lint with `ruff`. Tests with `pytest`.
- Secrets only in `.env` (gitignored). Keep `.env.example` up to date with variable names, no values.
- Snowflake auth: a dedicated service user with key-pair authentication and a custom role that has only the privileges the pipeline needs. The private key path goes in `.env`; the key file itself is never committed. Never hardcode credentials.
- Snowflake has no permanent free tier: the trial is 30 days or $400 of credits, whichever comes first, then usage is billed to a card. Write each phase's code and tests before running it against Snowflake, so trial time goes to running, not writing. Protect against surprise costs:
  - one X-Small warehouse with `AUTO_SUSPEND = 60` and `AUTO_RESUME = TRUE`
  - a resource monitor with a monthly credit quota that notifies early and suspends the warehouse at 100%
  - a statement timeout on the warehouse, so a runaway query can't keep burning credits
  - never `SELECT *` on large tables
  - keep raw usage logs as files in the stage; load only sessions and aggregates into tables
- Everything local runs through `docker-compose` (Postgres, helpdesk API, Airflow).
- Every phase updates the README: what was built, how to run it, design decisions.

## Honesty rules

- Never write a metric in the README or resume notes that wasn't produced by running the code.
- The README must state clearly which sources are real (Olist) and which are generated, and that insights from generated sources reflect the generation rules, not real customer behavior.

## How to work with me

- Work on one phase at a time. Start each phase with a short plan and wait for approval before writing code.
- Explain design decisions as you go; I need to understand them for interviews.
- Write tests alongside code, not after.
- Ask before adding a dependency or tool not listed above.
- Stop and tell me when something needs me to act (creating accounts, entering credentials, approving costs).
