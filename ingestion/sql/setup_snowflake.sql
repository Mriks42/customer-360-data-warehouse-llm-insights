-- One-time Snowflake account setup for the Customer 360 project.
--
-- Run it in a Snowsight SQL worksheet, signed in as yourself (ACCOUNTADMIN), with
-- "Run All". Before running, replace <PASTE_PUBLIC_KEY_HERE> (step 5) with the public key
-- that `make snowflake-keygen` prints. Safe to re-run: it creates only what's missing, and
-- step 5 also rotates the key.
--
-- What the pipeline gets is deliberately small: one role that can use one warehouse and
-- write in one schema, and one user that can only log in with a key pair.

USE ROLE ACCOUNTADMIN;

-- 1. Spending cap --------------------------------------------------------------------
-- 10 credits a month (X-Small = 1 credit per running hour). Emails at 50% and 80%,
-- suspends warehouses at 100% (running queries finish), and kills queries at 110%.
-- Set at the account level so it also covers the COMPUTE_WH that trial accounts start with.
-- Note: resource monitors cover warehouse compute only, not storage or serverless features.
CREATE RESOURCE MONITOR IF NOT EXISTS C360_MONITOR WITH
    CREDIT_QUOTA = 10
    FREQUENCY = MONTHLY
    START_TIMESTAMP = IMMEDIATELY
    TRIGGERS
        ON 50 PERCENT DO NOTIFY
        ON 80 PERCENT DO NOTIFY
        ON 100 PERCENT DO SUSPEND
        ON 110 PERCENT DO SUSPEND_IMMEDIATE;
ALTER ACCOUNT SET RESOURCE_MONITOR = C360_MONITOR;

-- 2. Warehouse -------------------------------------------------------------------------
-- Smallest size; stops billing after 60 idle seconds; wakes up on the next query;
-- any single statement is cancelled after 10 minutes.
CREATE WAREHOUSE IF NOT EXISTS C360_WH WITH
    WAREHOUSE_SIZE = XSMALL
    AUTO_SUSPEND = 60
    AUTO_RESUME = TRUE
    INITIALLY_SUSPENDED = TRUE
    STATEMENT_TIMEOUT_IN_SECONDS = 600
    COMMENT = 'Customer 360: ingestion and dbt';

-- 3. Database and raw schema ---------------------------------------------------------
CREATE DATABASE IF NOT EXISTS CUSTOMER_360;
CREATE SCHEMA IF NOT EXISTS CUSTOMER_360.RAW;

-- 4. Loader role: least privilege ----------------------------------------------------
-- It can run queries on C360_WH and create tables, stages and file formats in RAW.
-- Nothing else: no other schema, no account settings, no other warehouse.
CREATE ROLE IF NOT EXISTS C360_LOADER;
GRANT ROLE C360_LOADER TO ROLE SYSADMIN;  -- admins can see and manage what it creates
GRANT USAGE ON WAREHOUSE C360_WH TO ROLE C360_LOADER;
GRANT USAGE ON DATABASE CUSTOMER_360 TO ROLE C360_LOADER;
GRANT USAGE, CREATE TABLE, CREATE STAGE, CREATE FILE FORMAT
    ON SCHEMA CUSTOMER_360.RAW TO ROLE C360_LOADER;

-- 5. Service user: key pair only -----------------------------------------------------
-- TYPE = SERVICE: this user cannot log in with a password or through the web UI at all.
CREATE USER IF NOT EXISTS SVC_C360_LOADER
    TYPE = SERVICE
    DEFAULT_ROLE = C360_LOADER
    DEFAULT_WAREHOUSE = C360_WH
    DEFAULT_NAMESPACE = CUSTOMER_360.RAW
    COMMENT = 'Customer 360 ingestion pipeline (key-pair authentication only)';
ALTER USER SVC_C360_LOADER SET RSA_PUBLIC_KEY = '<PASTE_PUBLIC_KEY_HERE>';
GRANT ROLE C360_LOADER TO USER SVC_C360_LOADER;

-- 6. Check: the last result should show RSA_PUBLIC_KEY_FP with a SHA256 fingerprint.
SHOW GRANTS TO ROLE C360_LOADER;
DESC USER SVC_C360_LOADER;
