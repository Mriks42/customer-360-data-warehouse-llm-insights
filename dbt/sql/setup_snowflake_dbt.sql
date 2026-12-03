-- One-time Snowflake setup for dbt (Phase 4). Builds on ingestion/sql/setup_snowflake.sql.
--
-- Run it in a Snowsight SQL worksheet, signed in as yourself (ACCOUNTADMIN), with
-- "Run All". Before running, replace <PASTE_PUBLIC_KEY_HERE> (step 2) with the public key
-- that `make snowflake-keygen-dbt` prints. Safe to re-run; step 2 also rotates the key.
--
-- dbt gets its own role and its own service user, separate from the loader:
--   * C360_LOADER      writes RAW, and can't see what dbt builds
--   * C360_TRANSFORMER reads RAW (never writes it), and creates and owns the schemas dbt
--                      builds: STAGING, INTERMEDIATE, MARTS, SNAPSHOTS
-- A leaked key then exposes one job only, and each job's queries are easy to tell apart.

USE ROLE ACCOUNTADMIN;

-- 1. Transformer role: least privilege --------------------------------------------------
CREATE ROLE IF NOT EXISTS C360_TRANSFORMER;
GRANT ROLE C360_TRANSFORMER TO ROLE SYSADMIN;  -- admins can see and manage what it creates
GRANT USAGE ON WAREHOUSE C360_WH TO ROLE C360_TRANSFORMER;  -- same capped warehouse
GRANT USAGE ON DATABASE CUSTOMER_360 TO ROLE C360_TRANSFORMER;
GRANT CREATE SCHEMA ON DATABASE CUSTOMER_360 TO ROLE C360_TRANSFORMER;

-- Read-only on RAW. FUTURE covers tables the loader creates later, including tables it
-- replaces with `make snowflake-init RECREATE=1`.
GRANT USAGE ON SCHEMA CUSTOMER_360.RAW TO ROLE C360_TRANSFORMER;
GRANT SELECT ON ALL TABLES IN SCHEMA CUSTOMER_360.RAW TO ROLE C360_TRANSFORMER;
GRANT SELECT ON FUTURE TABLES IN SCHEMA CUSTOMER_360.RAW TO ROLE C360_TRANSFORMER;

-- 2. Service user: key pair only --------------------------------------------------------
CREATE USER IF NOT EXISTS SVC_C360_DBT
    TYPE = SERVICE
    DEFAULT_ROLE = C360_TRANSFORMER
    DEFAULT_WAREHOUSE = C360_WH
    DEFAULT_NAMESPACE = CUSTOMER_360
    COMMENT = 'Customer 360 dbt transformations (key-pair authentication only)';
ALTER USER SVC_C360_DBT SET RSA_PUBLIC_KEY = '<PASTE_PUBLIC_KEY_HERE>';
-- dbt's sessions run in UTC, like the DuckDB target (dbt/profiles.yml), so both engines
-- give the same CURRENT_TIMESTAMP and date casts.
ALTER USER SVC_C360_DBT SET TIMEZONE = 'UTC';
GRANT ROLE C360_TRANSFORMER TO USER SVC_C360_DBT;

-- 3. Check: SELECT on every RAW table (plus a FUTURE grant), and RSA_PUBLIC_KEY_FP in the
--    last result.
SHOW GRANTS TO ROLE C360_TRANSFORMER;
SHOW FUTURE GRANTS IN SCHEMA CUSTOMER_360.RAW;
DESC USER SVC_C360_DBT;
