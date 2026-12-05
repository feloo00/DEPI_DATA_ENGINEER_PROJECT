-- =====================================================================
-- 02_indexes.sql  -  indexes on frequently filtered / joined columns (T-SQL, idempotent)
-- =====================================================================

-- fact_sales: every analytical query joins on the dimension keys
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = 'ix_fact_sales_date_key')
    CREATE INDEX ix_fact_sales_date_key ON dw.fact_sales (date_key) INCLUDE (price, freight_value, order_status);
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = 'ix_fact_sales_customer_key')
    CREATE INDEX ix_fact_sales_customer_key ON dw.fact_sales (customer_key);
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = 'ix_fact_sales_product_key')
    CREATE INDEX ix_fact_sales_product_key ON dw.fact_sales (product_key) INCLUDE (price);
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = 'ix_fact_sales_seller_key')
    CREATE INDEX ix_fact_sales_seller_key ON dw.fact_sales (seller_key);
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = 'ix_fact_sales_status')
    CREATE INDEX ix_fact_sales_status ON dw.fact_sales (order_status);
-- (order_id, order_item_id) is indexed by its UNIQUE constraint (MERGE target)

-- dim_customer: SCD2 point-in-time lookups + "one current row per customer"
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = 'ix_dim_customer_validity')
    CREATE INDEX ix_dim_customer_validity ON dw.dim_customer (customer_unique_id, valid_from, valid_to);
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = 'ux_dim_customer_current')
    CREATE UNIQUE INDEX ux_dim_customer_current ON dw.dim_customer (customer_unique_id) WHERE is_current = 1;
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = 'ix_dim_customer_state')
    CREATE INDEX ix_dim_customer_state ON dw.dim_customer (state);

-- common slicing attributes
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = 'ix_dim_product_category')
    CREATE INDEX ix_dim_product_category ON dw.dim_product (category);
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = 'ix_dim_seller_state')
    CREATE INDEX ix_dim_seller_state ON dw.dim_seller (state);
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = 'ix_dim_date_year_month')
    CREATE INDEX ix_dim_date_year_month ON dw.dim_date (year, month_number);

-- Amazon benchmark area
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = 'ix_fact_amazon_review_product')
    CREATE INDEX ix_fact_amazon_review_product ON dw.fact_amazon_review (amazon_product_key) INCLUDE (rating);
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = 'ix_fact_amazon_review_date')
    CREATE INDEX ix_fact_amazon_review_date ON dw.fact_amazon_review (date_key);

-- bookkeeping
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = 'ix_rejected_run')
    CREATE INDEX ix_rejected_run ON etl.rejected_records (run_id, dataset);
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = 'ix_dq_results_run')
    CREATE INDEX ix_dq_results_run ON etl.dq_results (run_id);
GO
