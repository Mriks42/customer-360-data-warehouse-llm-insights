-- Olist operational database (OLTP).
--
-- Run by sources/postgres/load_olist.py, which drops/creates the target schema and sets
-- search_path first, so table names here are unqualified.
--
-- Design rules:
--   * Mirror the source. Column names (including Olist typos like product_name_lenght) and
--     values are kept as-is. Renames and cleanup happen in dbt staging, where they're tested.
--   * Constraints only where profiling showed the data satisfies them. Each one records a
--     verified fact about the data rather than a hope.
--   * IDs and zip prefixes are text: zip '01037' would lose its leading zero as an integer.
--   * Money is numeric(10,2), never float, so payment reconciliation compares exact sums.
--   * Timestamps are `timestamp` (no time zone): Olist stores São Paulo local time with no
--     offset, and storing it as-is avoids guessing. dbt converts to UTC.

CREATE TABLE product_category_name_translation (
    product_category_name         text PRIMARY KEY,
    product_category_name_english text NOT NULL
);

CREATE TABLE products (
    product_id                 varchar(32) PRIMARY KEY,
    -- Nullable (610 products), and 2 values are missing from the translation table,
    -- so there is deliberately no foreign key to product_category_name_translation.
    product_category_name      text,
    product_name_lenght        integer,
    product_description_lenght integer,
    product_photos_qty         integer,
    product_weight_g           integer,
    product_length_cm          integer,
    product_height_cm          integer,
    product_width_cm           integer
);

CREATE TABLE sellers (
    seller_id              varchar(32) PRIMARY KEY,
    seller_zip_code_prefix varchar(5) NOT NULL,
    seller_city            text       NOT NULL,
    seller_state           char(2)    NOT NULL
);

CREATE TABLE customer_accounts (
    customer_unique_id varchar(32) PRIMARY KEY,
    email              text        NOT NULL UNIQUE CHECK (email = lower(btrim(email))),
    first_name         text        NOT NULL,
    last_name          text        NOT NULL,
    created_at         timestamp   NOT NULL
);
COMMENT ON TABLE customer_accounts IS
    'GENERATED, not part of Olist. One row per real person (customer_unique_id) with a '
    'deterministic synthetic email and name from generators/identity.py. Emails use '
    'RFC 2606 reserved domains. created_at = first purchase.';

CREATE TABLE customers (
    customer_id              varchar(32) PRIMARY KEY,
    -- The real person. Olist's customer_id is minted per order, so keying on it
    -- overcounts customers and hides repeat buyers.
    customer_unique_id       varchar(32) NOT NULL REFERENCES customer_accounts,
    customer_zip_code_prefix varchar(5)  NOT NULL,
    customer_city            text        NOT NULL,
    customer_state           char(2)     NOT NULL
);
COMMENT ON TABLE customers IS
    'Olist customers: one row per ORDER (customer as of that order), not per person. '
    'Use customer_unique_id to count people.';
CREATE INDEX customers_customer_unique_id_idx ON customers (customer_unique_id);

CREATE TABLE orders (
    order_id                      varchar(32) PRIMARY KEY,
    -- UNIQUE holds in the data: each customer_id belongs to exactly one order.
    customer_id                   varchar(32) NOT NULL UNIQUE REFERENCES customers,
    order_status                  text        NOT NULL CHECK (order_status IN (
        'created', 'approved', 'invoiced', 'processing', 'shipped', 'delivered',
        'canceled', 'unavailable')),
    order_purchase_timestamp      timestamp   NOT NULL,
    order_approved_at             timestamp,
    order_delivered_carrier_date  timestamp,
    order_delivered_customer_date timestamp,
    order_estimated_delivery_date timestamp   NOT NULL,
    -- Olist has no change-tracking column; incremental extraction (Phase 2) needs a
    -- watermark. GREATEST ignores NULLs, so this is the latest lifecycle event so far.
    updated_at                    timestamp   GENERATED ALWAYS AS (GREATEST(
        order_purchase_timestamp, order_approved_at,
        order_delivered_carrier_date, order_delivered_customer_date)) STORED
);
COMMENT ON COLUMN orders.updated_at IS
    'DERIVED, not in Olist: latest of the purchase/approved/carrier/delivered timestamps.';
CREATE INDEX orders_updated_at_idx ON orders (updated_at);

CREATE TABLE order_items (
    order_id            varchar(32)   NOT NULL REFERENCES orders,
    order_item_id       integer       NOT NULL,
    product_id          varchar(32)   NOT NULL REFERENCES products,
    seller_id           varchar(32)   NOT NULL REFERENCES sellers,
    shipping_limit_date timestamp     NOT NULL,
    price               numeric(10,2) NOT NULL,
    freight_value       numeric(10,2) NOT NULL,
    PRIMARY KEY (order_id, order_item_id)
);
CREATE INDEX order_items_product_id_idx ON order_items (product_id);
CREATE INDEX order_items_seller_id_idx ON order_items (seller_id);

-- Some orders have several payment rows (e.g. voucher + card); one order has none.
CREATE TABLE order_payments (
    order_id             varchar(32)   NOT NULL REFERENCES orders,
    payment_sequential   integer       NOT NULL,
    payment_type         text          NOT NULL CHECK (payment_type IN (
        'credit_card', 'boleto', 'voucher', 'debit_card', 'not_defined')),
    payment_installments smallint      NOT NULL,
    payment_value        numeric(10,2) NOT NULL,
    PRIMARY KEY (order_id, payment_sequential)
);

-- review_id alone is NOT unique (789 repeat across orders) and some orders have several
-- reviews; the pair (review_id, order_id) is unique.
CREATE TABLE order_reviews (
    review_id               varchar(32) NOT NULL,
    order_id                varchar(32) NOT NULL REFERENCES orders,
    review_score            smallint    NOT NULL CHECK (review_score BETWEEN 1 AND 5),
    review_comment_title    text,
    review_comment_message  text,
    review_creation_date    timestamp   NOT NULL,
    review_answer_timestamp timestamp   NOT NULL,
    PRIMARY KEY (review_id, order_id)
);
CREATE INDEX order_reviews_order_id_idx ON order_reviews (order_id);

-- Many rows per zip prefix, including exact duplicates; no natural key exists, so a
-- surrogate key is added. The dedup rule belongs in dbt. No FK from customers: 157
-- customer zip prefixes don't appear here.
CREATE TABLE geolocation (
    geolocation_id              bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    geolocation_zip_code_prefix varchar(5)       NOT NULL,
    geolocation_lat             double precision NOT NULL,
    geolocation_lng             double precision NOT NULL,
    geolocation_city            text             NOT NULL,
    geolocation_state           char(2)          NOT NULL
);
CREATE INDEX geolocation_zip_code_prefix_idx ON geolocation (geolocation_zip_code_prefix);
