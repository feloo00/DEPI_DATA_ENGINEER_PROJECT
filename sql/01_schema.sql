-- =====================================================================
-- 01_schema.sql  -  E-commerce warehouse (PostgreSQL)
-- Idempotent: safe to run on every pipeline run.
--   staging : landing tables written by the load stage
--   dw      : star schema (dim_customer, dim_product, dim_date, fact_sales)
--   etl     : pipeline bookkeeping (runs, processed files, rejects, DQ results)
-- =====================================================================

CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS dw;
CREATE SCHEMA IF NOT EXISTS etl;

-- ---------------------------------------------------------------- etl
CREATE TABLE IF NOT EXISTS etl.pipeline_runs (
    run_id         TEXT PRIMARY KEY,
    status         TEXT        NOT NULL CHECK (status IN ('running', 'success', 'failed')),
    started_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    finished_at    TIMESTAMPTZ,
    stats          JSONB,
    error_message  TEXT
);

CREATE TABLE IF NOT EXISTS etl.file_registry (
    file_name      TEXT PRIMARY KEY,
    source         TEXT        NOT NULL,
    checksum       TEXT        NOT NULL,
    row_count      INTEGER,
    run_id         TEXT        REFERENCES etl.pipeline_runs (run_id),
    loaded_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS etl.rejected_records (
    reject_id      BIGSERIAL PRIMARY KEY,
    run_id         TEXT        NOT NULL,
    dataset        TEXT        NOT NULL,
    source_file    TEXT,
    reject_reasons TEXT        NOT NULL,
    record         JSONB,
    rejected_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS etl.dq_results (
    check_id       BIGSERIAL PRIMARY KEY,
    run_id         TEXT        NOT NULL,
    check_name     TEXT        NOT NULL,
    severity       TEXT        NOT NULL CHECK (severity IN ('error', 'warning')),
    passed         BOOLEAN     NOT NULL,
    observed_value NUMERIC,
    details        TEXT,
    checked_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- ---------------------------------------------------------------- staging
-- batch_* tables hold only the current run's cleaned data (truncated on every load)
CREATE TABLE IF NOT EXISTS staging.batch_customers (
    customer_id     TEXT NOT NULL,
    first_name      TEXT,
    last_name       TEXT,
    email           TEXT,
    phone           TEXT,
    city            TEXT,
    country         TEXT,
    segment         TEXT,
    signup_date     DATE,
    effective_from  TIMESTAMP,
    row_hash        CHAR(32),
    source_file     TEXT
);

CREATE TABLE IF NOT EXISTS staging.batch_products (
    product_id      INTEGER NOT NULL,
    product_name    TEXT,
    category        TEXT,
    brand           TEXT,
    list_price      NUMERIC(12,2),
    price_imputed   BOOLEAN,
    currency        TEXT,
    rating          NUMERIC(3,1),
    review_count    INTEGER,
    stock_status    TEXT,
    low_stock_units INTEGER,
    row_hash        CHAR(32)
);

CREATE TABLE IF NOT EXISTS staging.batch_sales (
    order_id        TEXT NOT NULL,
    line_number     INTEGER NOT NULL,
    customer_id     TEXT,
    product_id      INTEGER,
    order_date      DATE,
    date_key        INTEGER,
    quantity        INTEGER,
    unit_price      NUMERIC(12,2),
    discount_pct    NUMERIC(5,4),
    gross_amount    NUMERIC(12,2),
    discount_amount NUMERIC(12,2),
    net_amount      NUMERIC(12,2),
    order_status    TEXT,
    payment_method  TEXT,
    payment_status  TEXT,
    shipping_city   TEXT,
    source_file     TEXT
);

CREATE TABLE IF NOT EXISTS staging.batch_payments (
    transaction_id  TEXT NOT NULL,
    order_id        TEXT,
    payment_method  TEXT,
    amount          NUMERIC(12,2),
    currency        TEXT,
    payment_status  TEXT,
    processed_at    TIMESTAMP,
    source_file     TEXT
);

-- every payment ever received (upserted), used to keep fact payment columns current
CREATE TABLE IF NOT EXISTS staging.payments (
    transaction_id  TEXT PRIMARY KEY,
    order_id        TEXT          NOT NULL,
    payment_method  TEXT,
    amount          NUMERIC(12,2),
    currency        CHAR(3),
    payment_status  TEXT,
    processed_at    TIMESTAMP,
    source_file     TEXT,
    run_id          TEXT,
    loaded_at       TIMESTAMPTZ   NOT NULL DEFAULT now()
);

-- ---------------------------------------------------------------- dimensions
CREATE TABLE IF NOT EXISTS dw.dim_date (
    date_key        INTEGER PRIMARY KEY,          -- YYYYMMDD
    full_date       DATE        NOT NULL UNIQUE,
    day_of_month    SMALLINT    NOT NULL,
    day_name        TEXT        NOT NULL,
    day_of_week     SMALLINT    NOT NULL,         -- ISO: 1 = Monday
    is_weekend      BOOLEAN     NOT NULL,
    week_of_year    SMALLINT    NOT NULL,
    month_number    SMALLINT    NOT NULL,
    month_name      TEXT        NOT NULL,
    quarter         SMALLINT    NOT NULL,
    year            SMALLINT    NOT NULL,
    year_month      CHAR(7)     NOT NULL          -- 'YYYY-MM'
);

-- SCD Type 2: one row per version of a customer
CREATE TABLE IF NOT EXISTS dw.dim_customer (
    customer_key    SERIAL PRIMARY KEY,
    customer_id     TEXT        NOT NULL,         -- natural/business key
    first_name      TEXT,
    last_name       TEXT,
    full_name       TEXT GENERATED ALWAYS AS (trim(coalesce(first_name, '') || ' ' || coalesce(last_name, ''))) STORED,
    email           TEXT,
    phone           TEXT,
    city            TEXT,
    country         TEXT,
    segment         TEXT,
    signup_date     DATE,
    row_hash        CHAR(32)    NOT NULL,
    valid_from      TIMESTAMP   NOT NULL,
    valid_to        TIMESTAMP   NOT NULL DEFAULT '9999-12-31',
    is_current      BOOLEAN     NOT NULL DEFAULT TRUE,
    source_file     TEXT,
    inserted_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- SCD Type 1: overwritten with the latest attributes from the API + website
CREATE TABLE IF NOT EXISTS dw.dim_product (
    product_key     SERIAL PRIMARY KEY,
    product_id      INTEGER     NOT NULL UNIQUE,
    product_name    TEXT        NOT NULL,
    category        TEXT,
    brand           TEXT,
    list_price      NUMERIC(12,2),
    price_imputed   BOOLEAN     NOT NULL DEFAULT FALSE,
    currency        CHAR(3),
    rating          NUMERIC(3,1),
    review_count    INTEGER,
    stock_status    TEXT,
    low_stock_units INTEGER,
    row_hash        CHAR(32)    NOT NULL,
    inserted_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- ---------------------------------------------------------------- fact
-- grain: one row per order line
CREATE TABLE IF NOT EXISTS dw.fact_sales (
    sales_key       BIGSERIAL PRIMARY KEY,
    order_id        TEXT          NOT NULL,
    line_number     SMALLINT      NOT NULL,
    date_key        INTEGER       NOT NULL REFERENCES dw.dim_date (date_key),
    customer_key    INTEGER       NOT NULL REFERENCES dw.dim_customer (customer_key),
    product_key     INTEGER       NOT NULL REFERENCES dw.dim_product (product_key),
    quantity        INTEGER       NOT NULL CHECK (quantity > 0),
    unit_price      NUMERIC(12,2) NOT NULL CHECK (unit_price >= 0),
    discount_pct    NUMERIC(5,4)  NOT NULL DEFAULT 0,
    gross_amount    NUMERIC(12,2) NOT NULL,
    discount_amount NUMERIC(12,2) NOT NULL,
    net_amount      NUMERIC(12,2) NOT NULL,
    order_status    TEXT          NOT NULL,
    payment_method  TEXT,
    payment_status  TEXT,
    shipping_city   TEXT,
    source_file     TEXT,
    run_id          TEXT,
    inserted_at     TIMESTAMPTZ   NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ   NOT NULL DEFAULT now(),
    CONSTRAINT uq_fact_sales_order_line UNIQUE (order_id, line_number)
);

-- ---------------------------------------------------------------- dim_date seed
INSERT INTO dw.dim_date
SELECT to_char(d, 'YYYYMMDD')::int,
       d::date,
       extract(day FROM d)::smallint,
       trim(to_char(d, 'Day')),
       extract(isodow FROM d)::smallint,
       extract(isodow FROM d) IN (6, 7),
       extract(week FROM d)::smallint,
       extract(month FROM d)::smallint,
       trim(to_char(d, 'Month')),
       extract(quarter FROM d)::smallint,
       extract(year FROM d)::smallint,
       to_char(d, 'YYYY-MM')
FROM generate_series('2024-01-01'::date, '2028-12-31'::date, interval '1 day') AS g(d)
ON CONFLICT (date_key) DO NOTHING;
