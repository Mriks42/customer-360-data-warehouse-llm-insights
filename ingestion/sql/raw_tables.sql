-- RAW layer objects, owned by the loader role. Run with: make snowflake-init
-- (re-runnable: IF NOT EXISTS everywhere; `make snowflake-init RECREATE=1` replaces the
-- tables, never the stage, so landed files survive).
--
-- Raw keeps each source's own types:
--   * Postgres  -> typed columns (types are guaranteed by the source schema; via Parquet)
--   * CSV files -> text (a format surprise from an outside platform never fails a load;
--                  casting and tests happen in dbt staging)
--   * APIs      -> the original JSON in a VARIANT column, plus the few keys we filter on
--
-- Metadata columns on every table:
--   _WINDOW_KEY  incremental tables only: the source value the load window filters on
--   _SOURCE_FILE CSV tables only: the stage file each row came from
--   _LOAD_ID     joins to LOAD_LOG
--   _LOADED_AT   when the row landed (UTC)
--
-- No clustering keys: every table here is small enough that Snowflake's automatic
-- micro-partitioning prunes well. Revisit only if query profiles show full scans.
-- Format: one column per line (tests/ingestion/test_ddl_contracts.py parses this file).

USE SCHEMA RAW;

-- ---------------------------------------------------------------------------------------
-- Landing zone and file formats
-- ---------------------------------------------------------------------------------------

CREATE STAGE IF NOT EXISTS LANDING
    COMMENT = 'File landing zone: marketing exports, raw usage logs, per-load extract files';

-- USE_LOGICAL_TYPE: read Parquet DECIMAL and TIMESTAMP as numbers/timestamps, not raw ints.
CREATE FILE FORMAT IF NOT EXISTS FF_PARQUET
    TYPE = PARQUET
    USE_LOGICAL_TYPE = TRUE;

CREATE FILE FORMAT IF NOT EXISTS FF_JSON
    TYPE = JSON
    COMPRESSION = AUTO;

CREATE FILE FORMAT IF NOT EXISTS FF_CSV
    TYPE = CSV
    SKIP_HEADER = 1
    FIELD_OPTIONALLY_ENCLOSED_BY = '"'
    EMPTY_FIELD_AS_NULL = TRUE
    ENCODING = 'UTF8';

-- ---------------------------------------------------------------------------------------
-- Load log: one row per load attempt
-- ---------------------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS LOAD_LOG (
    LOAD_ID VARCHAR(32),
    SOURCE VARCHAR,
    TABLE_NAME VARCHAR,
    WINDOW_START DATE,
    WINDOW_END DATE,
    STATUS VARCHAR,
    ROWS_EXTRACTED NUMBER,
    ROWS_LOADED NUMBER,
    ROWS_DELETED NUMBER,
    FILES NUMBER,
    BYTES NUMBER,
    STARTED_AT TIMESTAMP_TZ,
    FINISHED_AT TIMESTAMP_TZ,
    ERROR VARCHAR
);

-- ---------------------------------------------------------------------------------------
-- Postgres (Olist OLTP). Column names mirror the source, typos included.
-- Full reload: no trustworthy change timestamp.
-- ---------------------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS POSTGRES_PRODUCT_CATEGORY_NAME_TRANSLATION (
    PRODUCT_CATEGORY_NAME VARCHAR,
    PRODUCT_CATEGORY_NAME_ENGLISH VARCHAR,
    _LOAD_ID VARCHAR(32),
    _LOADED_AT TIMESTAMP_TZ
);

CREATE TABLE IF NOT EXISTS POSTGRES_PRODUCTS (
    PRODUCT_ID VARCHAR(32),
    PRODUCT_CATEGORY_NAME VARCHAR,
    PRODUCT_NAME_LENGHT NUMBER(38, 0),
    PRODUCT_DESCRIPTION_LENGHT NUMBER(38, 0),
    PRODUCT_PHOTOS_QTY NUMBER(38, 0),
    PRODUCT_WEIGHT_G NUMBER(38, 0),
    PRODUCT_LENGTH_CM NUMBER(38, 0),
    PRODUCT_HEIGHT_CM NUMBER(38, 0),
    PRODUCT_WIDTH_CM NUMBER(38, 0),
    _LOAD_ID VARCHAR(32),
    _LOADED_AT TIMESTAMP_TZ
);

CREATE TABLE IF NOT EXISTS POSTGRES_SELLERS (
    SELLER_ID VARCHAR(32),
    SELLER_ZIP_CODE_PREFIX VARCHAR(5),
    SELLER_CITY VARCHAR,
    SELLER_STATE VARCHAR(2),
    _LOAD_ID VARCHAR(32),
    _LOADED_AT TIMESTAMP_TZ
);

CREATE TABLE IF NOT EXISTS POSTGRES_CUSTOMER_ACCOUNTS (
    CUSTOMER_UNIQUE_ID VARCHAR(32),
    EMAIL VARCHAR,
    FIRST_NAME VARCHAR,
    LAST_NAME VARCHAR,
    CREATED_AT TIMESTAMP_NTZ,
    _LOAD_ID VARCHAR(32),
    _LOADED_AT TIMESTAMP_TZ
);

CREATE TABLE IF NOT EXISTS POSTGRES_CUSTOMERS (
    CUSTOMER_ID VARCHAR(32),
    CUSTOMER_UNIQUE_ID VARCHAR(32),
    CUSTOMER_ZIP_CODE_PREFIX VARCHAR(5),
    CUSTOMER_CITY VARCHAR,
    CUSTOMER_STATE VARCHAR(2),
    _LOAD_ID VARCHAR(32),
    _LOADED_AT TIMESTAMP_TZ
);

CREATE TABLE IF NOT EXISTS POSTGRES_GEOLOCATION (
    GEOLOCATION_ID NUMBER(38, 0),
    GEOLOCATION_ZIP_CODE_PREFIX VARCHAR(5),
    GEOLOCATION_LAT FLOAT,
    GEOLOCATION_LNG FLOAT,
    GEOLOCATION_CITY VARCHAR,
    GEOLOCATION_STATE VARCHAR(2),
    _LOAD_ID VARCHAR(32),
    _LOADED_AT TIMESTAMP_TZ
);

-- Incremental. _WINDOW_KEY is São Paulo local time, like every Olist timestamp.

CREATE TABLE IF NOT EXISTS POSTGRES_ORDERS (
    ORDER_ID VARCHAR(32),
    CUSTOMER_ID VARCHAR(32),
    ORDER_STATUS VARCHAR,
    ORDER_PURCHASE_TIMESTAMP TIMESTAMP_NTZ,
    ORDER_APPROVED_AT TIMESTAMP_NTZ,
    ORDER_DELIVERED_CARRIER_DATE TIMESTAMP_NTZ,
    ORDER_DELIVERED_CUSTOMER_DATE TIMESTAMP_NTZ,
    ORDER_ESTIMATED_DELIVERY_DATE TIMESTAMP_NTZ,
    UPDATED_AT TIMESTAMP_NTZ,
    _WINDOW_KEY TIMESTAMP_NTZ,
    _LOAD_ID VARCHAR(32),
    _LOADED_AT TIMESTAMP_TZ
);

-- Items and payments have no timestamp of their own: they travel with their order, so
-- their window key is the parent order's updated_at.
CREATE TABLE IF NOT EXISTS POSTGRES_ORDER_ITEMS (
    ORDER_ID VARCHAR(32),
    ORDER_ITEM_ID NUMBER(38, 0),
    PRODUCT_ID VARCHAR(32),
    SELLER_ID VARCHAR(32),
    SHIPPING_LIMIT_DATE TIMESTAMP_NTZ,
    PRICE NUMBER(10, 2),
    FREIGHT_VALUE NUMBER(10, 2),
    _WINDOW_KEY TIMESTAMP_NTZ,
    _LOAD_ID VARCHAR(32),
    _LOADED_AT TIMESTAMP_TZ
);

CREATE TABLE IF NOT EXISTS POSTGRES_ORDER_PAYMENTS (
    ORDER_ID VARCHAR(32),
    PAYMENT_SEQUENTIAL NUMBER(38, 0),
    PAYMENT_TYPE VARCHAR,
    PAYMENT_INSTALLMENTS NUMBER(38, 0),
    PAYMENT_VALUE NUMBER(10, 2),
    _WINDOW_KEY TIMESTAMP_NTZ,
    _LOAD_ID VARCHAR(32),
    _LOADED_AT TIMESTAMP_TZ
);

-- Window key: review_answer_timestamp, the latest timestamp on a review.
CREATE TABLE IF NOT EXISTS POSTGRES_ORDER_REVIEWS (
    REVIEW_ID VARCHAR(32),
    ORDER_ID VARCHAR(32),
    REVIEW_SCORE NUMBER(38, 0),
    REVIEW_COMMENT_TITLE VARCHAR,
    REVIEW_COMMENT_MESSAGE VARCHAR,
    REVIEW_CREATION_DATE TIMESTAMP_NTZ,
    REVIEW_ANSWER_TIMESTAMP TIMESTAMP_NTZ,
    _WINDOW_KEY TIMESTAMP_NTZ,
    _LOAD_ID VARCHAR(32),
    _LOADED_AT TIMESTAMP_TZ
);

-- ---------------------------------------------------------------------------------------
-- Helpdesk API. Window key: updated_at converted to naive UTC.
-- ---------------------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS HELPDESK_TICKETS (
    TICKET_ID NUMBER(38, 0),
    UPDATED_AT TIMESTAMP_TZ,
    PAYLOAD VARIANT,
    _WINDOW_KEY TIMESTAMP_NTZ,
    _LOAD_ID VARCHAR(32),
    _LOADED_AT TIMESTAMP_TZ
);

-- ---------------------------------------------------------------------------------------
-- Marketing exports (CSV, kept as text). Window key: the file's day (dt=YYYY-MM-DD).
-- ---------------------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS MARKETING_CAMPAIGNS (
    CAMPAIGN_ID VARCHAR,
    CAMPAIGN_NAME VARCHAR,
    CHANNEL VARCHAR,
    OBJECTIVE VARCHAR,
    START_DATE VARCHAR,
    END_DATE VARCHAR,
    CREATED_AT VARCHAR,
    _SOURCE_FILE VARCHAR,
    _WINDOW_KEY DATE,
    _LOAD_ID VARCHAR(32),
    _LOADED_AT TIMESTAMP_TZ
);

CREATE TABLE IF NOT EXISTS MARKETING_EMAIL_EVENTS (
    EVENT_ID VARCHAR,
    EVENT_TYPE VARCHAR,
    EVENT_TS VARCHAR,
    CAMPAIGN_ID VARCHAR,
    USER_HASH VARCHAR,
    LINK_URL VARCHAR,
    _SOURCE_FILE VARCHAR,
    _WINDOW_KEY DATE,
    _LOAD_ID VARCHAR(32),
    _LOADED_AT TIMESTAMP_TZ
);

CREATE TABLE IF NOT EXISTS MARKETING_EMAIL_ATTRIBUTIONS (
    ORDER_ID VARCHAR,
    USER_HASH VARCHAR,
    CAMPAIGN_ID VARCHAR,
    CLICK_TS VARCHAR,
    ATTRIBUTED_AT VARCHAR,
    REVENUE_BRL VARCHAR,
    ATTRIBUTION_MODEL VARCHAR,
    _SOURCE_FILE VARCHAR,
    _WINDOW_KEY DATE,
    _LOAD_ID VARCHAR(32),
    _LOADED_AT TIMESTAMP_TZ
);

CREATE TABLE IF NOT EXISTS MARKETING_AD_SPEND (
    DATE VARCHAR,
    CHANNEL VARCHAR,
    CAMPAIGN_ID VARCHAR,
    IMPRESSIONS VARCHAR,
    CLICKS VARCHAR,
    SPEND_BRL VARCHAR,
    _SOURCE_FILE VARCHAR,
    _WINDOW_KEY DATE,
    _LOAD_ID VARCHAR(32),
    _LOADED_AT TIMESTAMP_TZ
);

-- ---------------------------------------------------------------------------------------
-- Salesforce Contacts (full reload; 1,000 rows plus any demo contacts in the org)
-- ---------------------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS SALESFORCE_CONTACTS (
    ID VARCHAR(18),
    SYSTEM_MODSTAMP TIMESTAMP_TZ,
    PAYLOAD VARIANT,
    _LOAD_ID VARCHAR(32),
    _LOADED_AT TIMESTAMP_TZ
);

-- ---------------------------------------------------------------------------------------
-- FX rates, BRL -> USD (ECB reference rates via Frankfurter). Business days only;
-- weekends and holidays are filled in dbt. Window key: the rate date.
-- ---------------------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS FX_RATES (
    RATE_DATE DATE,
    PAYLOAD VARIANT,
    _WINDOW_KEY DATE,
    _LOAD_ID VARCHAR(32),
    _LOADED_AT TIMESTAMP_TZ
);

-- ---------------------------------------------------------------------------------------
-- Usage features, built by Spark (Phase 3) from the raw usage logs in the stage. Raw
-- events never become a table; only these two do. From dbt's point of view they are
-- sources produced outside dbt, like every other table in RAW.
-- Days are São Paulo calendar days: a session counts, whole, toward the day it starts.
-- ---------------------------------------------------------------------------------------

-- One row per session (one device's events with no gap over 30 minutes).
-- Incremental: window key = ACTIVITY_DATE. Spark writes these exact columns (contract test).
CREATE TABLE IF NOT EXISTS USAGE_SESSIONS (
    SESSION_ID VARCHAR(32),
    DEVICE_ID VARCHAR(36),
    PLATFORM VARCHAR,
    ACTIVITY_DATE DATE,
    SESSION_START TIMESTAMP_TZ,
    SESSION_END TIMESTAMP_TZ,
    DURATION_SECONDS NUMBER(12, 3),
    EVENT_COUNT NUMBER(10, 0),
    PAGE_VIEWS NUMBER(10, 0),
    PRODUCT_VIEWS NUMBER(10, 0),
    SEARCHES NUMBER(10, 0),
    ADD_TO_CARTS NUMBER(10, 0),
    REMOVE_FROM_CARTS NUMBER(10, 0),
    CHECKOUTS_STARTED NUMBER(10, 0),
    LOGINS NUMBER(10, 0),
    PURCHASES NUMBER(10, 0),
    DISTINCT_PRODUCTS_VIEWED NUMBER(10, 0),
    ORDER_IDS ARRAY,
    LANDING_PAGE VARCHAR,
    UTM_SOURCE VARCHAR,
    UTM_MEDIUM VARCHAR,
    UTM_CAMPAIGN VARCHAR,
    SESSION_USER_HASH VARCHAR(64),
    LOGIN_USER_COUNT NUMBER(10, 0),
    CROSSES_MIDNIGHT BOOLEAN,
    _WINDOW_KEY DATE,
    _LOAD_ID VARCHAR(32),
    _LOADED_AT TIMESTAMP_TZ
);

-- One row per São Paulo day and user_hash (sha256 of the email, as on login events).
-- Additive counts only, so any period is a SUM (DEVICES is the exception: distinct per day).
-- Full reload every run: a login today can re-attribute a device's earlier anonymous sessions.
CREATE TABLE IF NOT EXISTS USAGE_CUSTOMER_DAILY (
    ACTIVITY_DATE DATE,
    USER_HASH VARCHAR(64),
    SESSIONS NUMBER(10, 0),
    SESSIONS_LOGGED_IN NUMBER(10, 0),
    SESSIONS_STITCHED NUMBER(10, 0),
    DEVICES NUMBER(10, 0),
    ACTIVE_SECONDS NUMBER(14, 3),
    EVENTS NUMBER(10, 0),
    PRODUCT_VIEWS NUMBER(10, 0),
    SEARCHES NUMBER(10, 0),
    ADD_TO_CARTS NUMBER(10, 0),
    CHECKOUTS_STARTED NUMBER(10, 0),
    PURCHASES NUMBER(10, 0),
    CART_ABANDON_SESSIONS NUMBER(10, 0),
    EMAIL_SESSIONS NUMBER(10, 0),
    PAID_SESSIONS NUMBER(10, 0),
    _LOAD_ID VARCHAR(32),
    _LOADED_AT TIMESTAMP_TZ
);
