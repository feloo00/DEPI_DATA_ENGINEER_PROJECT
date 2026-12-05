-- =====================================================================
-- 02_indexes.sql  -  indexes on frequently filtered / joined columns
-- =====================================================================

-- fact_sales: every analytical query joins on these foreign keys
CREATE INDEX IF NOT EXISTS ix_fact_sales_date_key      ON dw.fact_sales (date_key);
CREATE INDEX IF NOT EXISTS ix_fact_sales_customer_key  ON dw.fact_sales (customer_key);
CREATE INDEX IF NOT EXISTS ix_fact_sales_product_key   ON dw.fact_sales (product_key);
CREATE INDEX IF NOT EXISTS ix_fact_sales_order_status  ON dw.fact_sales (order_status);
-- (order_id, line_number) is already indexed by its UNIQUE constraint

-- dim_customer: SCD2 lookups by business key + validity window, current-row filter
CREATE INDEX IF NOT EXISTS ix_dim_customer_id_validity ON dw.dim_customer (customer_id, valid_from, valid_to);
CREATE UNIQUE INDEX IF NOT EXISTS ux_dim_customer_current
    ON dw.dim_customer (customer_id) WHERE is_current;     -- at most one current version
CREATE INDEX IF NOT EXISTS ix_dim_customer_country     ON dw.dim_customer (country);

-- dim_product / dim_date: common slicing attributes
CREATE INDEX IF NOT EXISTS ix_dim_product_category     ON dw.dim_product (category);
CREATE INDEX IF NOT EXISTS ix_dim_date_year_month      ON dw.dim_date (year, month_number);

-- staging / etl
CREATE INDEX IF NOT EXISTS ix_staging_payments_order   ON staging.payments (order_id);
CREATE INDEX IF NOT EXISTS ix_rejected_run             ON etl.rejected_records (run_id, dataset);
CREATE INDEX IF NOT EXISTS ix_dq_results_run           ON etl.dq_results (run_id);
