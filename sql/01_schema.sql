-- =====================================================================
-- 01_schema.sql  -  E-commerce warehouse on Microsoft SQL Server (T-SQL)
-- Idempotent: safe to run on every pipeline run. Batches are separated by GO.
--   staging : current run's cleaned data (batch_* tables, truncated per load)
--   dw      : star schema (fact_sales + dims) and the Amazon benchmark area
--   etl     : pipeline bookkeeping (runs, processed files, rejects, DQ results)
-- =====================================================================
IF SCHEMA_ID('staging') IS NULL EXEC('CREATE SCHEMA staging');
IF SCHEMA_ID('dw')      IS NULL EXEC('CREATE SCHEMA dw');
IF SCHEMA_ID('etl')     IS NULL EXEC('CREATE SCHEMA etl');
GO

-- ---------------------------------------------------------------- etl
IF OBJECT_ID('etl.pipeline_runs') IS NULL
CREATE TABLE etl.pipeline_runs (
    run_id          NVARCHAR(250)  NOT NULL PRIMARY KEY,
    status          VARCHAR(10)    NOT NULL CHECK (status IN ('running', 'success', 'failed')),
    started_at      DATETIME2(0)   NOT NULL DEFAULT SYSUTCDATETIME(),
    finished_at     DATETIME2(0)   NULL,
    stats           NVARCHAR(MAX)  NULL CHECK (stats IS NULL OR ISJSON(stats) = 1),
    error_message   NVARCHAR(2000) NULL
);
GO
IF OBJECT_ID('etl.file_registry') IS NULL
CREATE TABLE etl.file_registry (
    file_name   NVARCHAR(400) NOT NULL PRIMARY KEY,
    source      VARCHAR(50)   NOT NULL,
    checksum    VARCHAR(200)  NOT NULL,
    row_count   INT           NULL,
    run_id      NVARCHAR(250) NULL REFERENCES etl.pipeline_runs (run_id),
    loaded_at   DATETIME2(0)  NOT NULL DEFAULT SYSUTCDATETIME()
);
GO
IF OBJECT_ID('etl.rejected_records') IS NULL
CREATE TABLE etl.rejected_records (
    reject_id       BIGINT IDENTITY PRIMARY KEY,
    run_id          NVARCHAR(250)  NOT NULL,
    dataset         VARCHAR(50)    NOT NULL,
    source_file     NVARCHAR(400)  NULL,
    reject_reasons  VARCHAR(400)   NOT NULL,
    record          NVARCHAR(MAX)  NULL,
    rejected_at     DATETIME2(0)   NOT NULL DEFAULT SYSUTCDATETIME()
);
GO
IF OBJECT_ID('etl.dq_results') IS NULL
CREATE TABLE etl.dq_results (
    check_id        BIGINT IDENTITY PRIMARY KEY,
    run_id          NVARCHAR(250) NOT NULL,
    check_name      VARCHAR(100)  NOT NULL,
    severity        VARCHAR(10)   NOT NULL CHECK (severity IN ('error', 'warning')),
    passed          BIT           NOT NULL,
    observed_value  DECIMAL(18,4) NULL,
    details         NVARCHAR(400) NULL,
    checked_at      DATETIME2(0)  NOT NULL DEFAULT SYSUTCDATETIME()
);
GO

-- ---------------------------------------------------------------- staging (per-run)
IF OBJECT_ID('staging.batch_customers') IS NULL
CREATE TABLE staging.batch_customers (
    customer_unique_id CHAR(32) NOT NULL, zip_code_prefix CHAR(5), city NVARCHAR(100), state CHAR(2),
    first_seen DATETIME2(0), effective_from DATETIME2(0), row_hash CHAR(32), source_file NVARCHAR(400)
);
IF OBJECT_ID('staging.batch_products') IS NULL
CREATE TABLE staging.batch_products (
    product_id CHAR(32) NOT NULL, category_pt NVARCHAR(100), category NVARCHAR(100),
    name_length INT, description_length INT, photos_qty INT, weight_g DECIMAL(12,2),
    length_cm DECIMAL(10,2), height_cm DECIMAL(10,2), width_cm DECIMAL(10,2), volume_cm3 DECIMAL(14,0),
    row_hash CHAR(32)
);
IF OBJECT_ID('staging.batch_sellers') IS NULL
CREATE TABLE staging.batch_sellers (
    seller_id CHAR(32) NOT NULL, zip_code_prefix CHAR(5), city NVARCHAR(100), state CHAR(2), row_hash CHAR(32)
);
IF OBJECT_ID('staging.batch_states') IS NULL
CREATE TABLE staging.batch_states (
    state_code CHAR(2) NOT NULL, state_name NVARCHAR(60), capital NVARCHAR(60), region VARCHAR(20),
    area_km2 DECIMAL(12,1), population BIGINT, hdi DECIMAL(4,3), source_url NVARCHAR(300), row_hash CHAR(32)
);
IF OBJECT_ID('staging.batch_sales') IS NULL
CREATE TABLE staging.batch_sales (
    order_id CHAR(32) NOT NULL, order_item_id INT NOT NULL, customer_unique_id CHAR(32),
    product_id CHAR(32), seller_id CHAR(32), date_key INT, purchase_ts DATETIME2(0),
    approved_ts DATETIME2(0), delivered_carrier_ts DATETIME2(0), delivered_customer_ts DATETIME2(0),
    estimated_delivery_ts DATETIME2(0), order_status VARCHAR(20), price DECIMAL(12,2),
    freight_value DECIMAL(12,2), item_total DECIMAL(12,2), payment_type VARCHAR(20),
    payment_installments INT, payment_count INT, paid_amount DECIMAL(12,2), voucher_used BIT,
    review_score DECIMAL(3,2), review_count INT, has_review_comment BIT, delivery_days DECIMAL(6,1),
    is_delivered BIT, is_late BIT, source_file NVARCHAR(400)
);
IF OBJECT_ID('staging.batch_amazon_products') IS NULL
CREATE TABLE staging.batch_amazon_products (
    parent_asin VARCHAR(20) NOT NULL, title NVARCHAR(500), main_category NVARCHAR(100), store NVARCHAR(200),
    price_usd DECIMAL(12,2), average_rating DECIMAL(2,1), rating_number INT, row_hash CHAR(32)
);
IF OBJECT_ID('staging.batch_amazon_reviews') IS NULL
CREATE TABLE staging.batch_amazon_reviews (
    review_id CHAR(32) NOT NULL, parent_asin VARCHAR(20), user_id VARCHAR(64), review_ts DATETIME2(3),
    date_key INT, rating TINYINT, title NVARCHAR(300), text_length INT, helpful_votes INT,
    verified_purchase BIT
);
GO

-- ---------------------------------------------------------------- dimensions
IF OBJECT_ID('dw.dim_date') IS NULL
CREATE TABLE dw.dim_date (
    date_key      INT          NOT NULL PRIMARY KEY,      -- YYYYMMDD
    full_date     DATE         NOT NULL UNIQUE,
    day_of_month  TINYINT      NOT NULL,
    day_name      VARCHAR(10)  NOT NULL,
    day_of_week   TINYINT      NOT NULL,                  -- ISO: 1 = Monday
    is_weekend    BIT          NOT NULL,
    week_of_year  TINYINT      NOT NULL,                  -- ISO week
    month_number  TINYINT      NOT NULL,
    month_name    VARCHAR(10)  NOT NULL,
    quarter       TINYINT      NOT NULL,
    year          SMALLINT     NOT NULL,
    year_month    CHAR(7)      NOT NULL                   -- 'YYYY-MM'
);
GO
-- scraped from Wikipedia (outrigger of dim_customer / dim_seller via state code)
IF OBJECT_ID('dw.dim_state') IS NULL
CREATE TABLE dw.dim_state (
    state_code   CHAR(2)       NOT NULL PRIMARY KEY,
    state_name   NVARCHAR(60)  NOT NULL,
    capital      NVARCHAR(60)  NULL,
    region       VARCHAR(20)   NULL,
    area_km2     DECIMAL(12,1) NULL,
    population   BIGINT        NULL,
    hdi          DECIMAL(4,3)  NULL,
    source_url   NVARCHAR(300) NULL,
    row_hash     CHAR(32)      NOT NULL,
    updated_at   DATETIME2(0)  NOT NULL DEFAULT SYSUTCDATETIME()
);
GO
-- SCD Type 2: one row per address version of a customer (person = customer_unique_id)
IF OBJECT_ID('dw.dim_customer') IS NULL
CREATE TABLE dw.dim_customer (
    customer_key        INT IDENTITY  NOT NULL PRIMARY KEY,
    customer_unique_id  CHAR(32)      NOT NULL,           -- business key
    zip_code_prefix     CHAR(5)       NULL,
    city                NVARCHAR(100) NULL,
    state               CHAR(2)       NULL,
    first_seen          DATETIME2(0)  NULL,
    row_hash            CHAR(32)      NOT NULL,
    valid_from          DATETIME2(0)  NOT NULL,
    valid_to            DATETIME2(0)  NOT NULL DEFAULT '9999-12-31',
    is_current          BIT           NOT NULL DEFAULT 1,
    source_file         NVARCHAR(400) NULL,
    inserted_at         DATETIME2(0)  NOT NULL DEFAULT SYSUTCDATETIME()
);
GO
-- SCD Type 1
IF OBJECT_ID('dw.dim_product') IS NULL
CREATE TABLE dw.dim_product (
    product_key         INT IDENTITY  NOT NULL PRIMARY KEY,
    product_id          CHAR(32)      NOT NULL UNIQUE,
    category            NVARCHAR(100) NOT NULL,           -- English, human readable
    category_pt         NVARCHAR(100) NULL,               -- original Portuguese name
    name_length         INT NULL, description_length INT NULL, photos_qty INT NULL,
    weight_g            DECIMAL(12,2) NULL,
    length_cm DECIMAL(10,2) NULL, height_cm DECIMAL(10,2) NULL, width_cm DECIMAL(10,2) NULL,
    volume_cm3          DECIMAL(14,0) NULL,
    row_hash            CHAR(32)      NOT NULL,
    inserted_at         DATETIME2(0)  NOT NULL DEFAULT SYSUTCDATETIME(),
    updated_at          DATETIME2(0)  NOT NULL DEFAULT SYSUTCDATETIME()
);
GO
IF OBJECT_ID('dw.dim_seller') IS NULL
CREATE TABLE dw.dim_seller (
    seller_key       INT IDENTITY  NOT NULL PRIMARY KEY,
    seller_id        CHAR(32)      NOT NULL UNIQUE,
    zip_code_prefix  CHAR(5)       NULL,
    city             NVARCHAR(100) NULL,
    state            CHAR(2)       NULL,
    row_hash         CHAR(32)      NOT NULL,
    inserted_at      DATETIME2(0)  NOT NULL DEFAULT SYSUTCDATETIME(),
    updated_at       DATETIME2(0)  NOT NULL DEFAULT SYSUTCDATETIME()
);
GO

-- ---------------------------------------------------------------- fact (grain: one order item)
IF OBJECT_ID('dw.fact_sales') IS NULL
CREATE TABLE dw.fact_sales (
    sales_key              BIGINT IDENTITY NOT NULL PRIMARY KEY,
    order_id               CHAR(32)      NOT NULL,
    order_item_id          INT           NOT NULL,
    date_key               INT           NOT NULL REFERENCES dw.dim_date (date_key),
    customer_key           INT           NOT NULL REFERENCES dw.dim_customer (customer_key),
    product_key            INT           NOT NULL REFERENCES dw.dim_product (product_key),
    seller_key             INT           NOT NULL REFERENCES dw.dim_seller (seller_key),
    order_status           VARCHAR(20)   NOT NULL,
    price                  DECIMAL(12,2) NOT NULL CHECK (price > 0),
    freight_value          DECIMAL(12,2) NOT NULL CHECK (freight_value >= 0),
    item_total             DECIMAL(12,2) NOT NULL,
    payment_type           VARCHAR(20)   NULL,
    payment_installments   INT           NULL,
    order_paid_amount      DECIMAL(12,2) NULL,             -- order level (repeated per item)
    voucher_used           BIT           NULL,
    review_score           DECIMAL(3,2)  NULL,             -- order level
    purchase_ts            DATETIME2(0)  NOT NULL,
    approved_ts            DATETIME2(0)  NULL,
    delivered_customer_ts  DATETIME2(0)  NULL,
    estimated_delivery_ts  DATETIME2(0)  NULL,
    delivery_days          DECIMAL(6,1)  NULL,
    is_delivered           BIT           NOT NULL,
    is_late                BIT           NULL,
    source_file            NVARCHAR(400) NULL,
    run_id                 NVARCHAR(250) NULL,
    inserted_at            DATETIME2(0)  NOT NULL DEFAULT SYSUTCDATETIME(),
    updated_at             DATETIME2(0)  NOT NULL DEFAULT SYSUTCDATETIME(),
    CONSTRAINT uq_fact_sales_order_item UNIQUE (order_id, order_item_id)
);
GO

-- ---------------------------------------------------------------- Amazon benchmark area
IF OBJECT_ID('dw.dim_amazon_product') IS NULL
CREATE TABLE dw.dim_amazon_product (
    amazon_product_key  INT IDENTITY  NOT NULL PRIMARY KEY,
    parent_asin         VARCHAR(20)   NOT NULL UNIQUE,
    title               NVARCHAR(500) NULL,
    main_category       NVARCHAR(100) NULL,
    store               NVARCHAR(200) NULL,
    price_usd           DECIMAL(12,2) NULL,
    average_rating      DECIMAL(2,1)  NULL,
    rating_number       INT           NULL,
    row_hash            CHAR(32)      NOT NULL,
    inserted_at         DATETIME2(0)  NOT NULL DEFAULT SYSUTCDATETIME(),
    updated_at          DATETIME2(0)  NOT NULL DEFAULT SYSUTCDATETIME()
);
GO
IF OBJECT_ID('dw.fact_amazon_review') IS NULL
CREATE TABLE dw.fact_amazon_review (
    review_key          BIGINT IDENTITY NOT NULL PRIMARY KEY,
    review_id           CHAR(32)      NOT NULL UNIQUE,     -- md5(user|asin|timestamp)
    amazon_product_key  INT           NOT NULL REFERENCES dw.dim_amazon_product (amazon_product_key),
    date_key            INT           NOT NULL REFERENCES dw.dim_date (date_key),
    rating              TINYINT       NOT NULL CHECK (rating BETWEEN 1 AND 5),
    helpful_votes       INT           NOT NULL DEFAULT 0,
    verified_purchase   BIT           NOT NULL,
    title               NVARCHAR(300) NULL,
    text_length         INT           NULL,
    review_ts           DATETIME2(3)  NOT NULL,
    run_id              NVARCHAR(250) NULL,
    inserted_at         DATETIME2(0)  NOT NULL DEFAULT SYSUTCDATETIME()
);
GO

-- ---------------------------------------------------------------- dim_date seed (2000-2030)
IF NOT EXISTS (SELECT 1 FROM dw.dim_date)
BEGIN
    WITH n AS (
        SELECT TOP (DATEDIFF(DAY, '2000-01-01', '2030-12-31') + 1)
               ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) - 1 AS i
        FROM sys.all_objects a CROSS JOIN sys.all_objects b
    ), d AS (SELECT DATEADD(DAY, i, CAST('2000-01-01' AS DATE)) AS dt FROM n)
    INSERT INTO dw.dim_date
    SELECT CONVERT(INT, FORMAT(dt, 'yyyyMMdd')), dt, DAY(dt),
           DATENAME(WEEKDAY, dt),
           (DATEPART(WEEKDAY, dt) + @@DATEFIRST - 2) % 7 + 1,
           CASE WHEN (DATEPART(WEEKDAY, dt) + @@DATEFIRST - 2) % 7 + 1 IN (6, 7) THEN 1 ELSE 0 END,
           DATEPART(ISO_WEEK, dt), MONTH(dt), DATENAME(MONTH, dt), DATEPART(QUARTER, dt), YEAR(dt),
           FORMAT(dt, 'yyyy-MM')
    FROM d;
END
GO
