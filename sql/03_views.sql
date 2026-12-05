-- =====================================================================
-- 03_views.sql  -  analytical views for common reporting questions
-- "Revenue" = net_amount of order lines that were not cancelled/returned.
-- =====================================================================

-- Base view: fact joined to all dimensions (current + historical attributes)
CREATE OR REPLACE VIEW dw.vw_sales_detail AS
SELECT f.order_id,
       f.line_number,
       d.full_date        AS order_date,
       d.year, d.quarter, d.month_number, d.year_month, d.day_name, d.is_weekend,
       c.customer_id,
       c.full_name        AS customer_name,
       c.city             AS customer_city,     -- city at the time of the order (SCD2)
       c.country          AS customer_country,
       c.segment          AS customer_segment,
       p.product_id, p.product_name, p.category, p.brand,
       f.quantity, f.unit_price, f.discount_pct,
       f.gross_amount, f.discount_amount, f.net_amount,
       f.order_status, f.payment_method, f.payment_status, f.shipping_city,
       f.order_status NOT IN ('cancelled', 'returned') AS is_revenue
FROM dw.fact_sales f
JOIN dw.dim_date     d ON d.date_key     = f.date_key
JOIN dw.dim_customer c ON c.customer_key = f.customer_key
JOIN dw.dim_product  p ON p.product_key  = f.product_key;

-- Daily sales KPIs
CREATE OR REPLACE VIEW dw.vw_daily_sales AS
SELECT d.full_date                                             AS order_date,
       count(DISTINCT f.order_id)                              AS orders,
       sum(f.quantity)                                         AS units_sold,
       sum(f.net_amount) FILTER (WHERE f.order_status NOT IN ('cancelled','returned')) AS revenue,
       round(sum(f.net_amount) FILTER (WHERE f.order_status NOT IN ('cancelled','returned'))
             / NULLIF(count(DISTINCT f.order_id) FILTER (WHERE f.order_status NOT IN ('cancelled','returned')), 0), 2)
                                                               AS avg_order_value
FROM dw.fact_sales f
JOIN dw.dim_date d ON d.date_key = f.date_key
GROUP BY d.full_date;

-- Monthly revenue by product category, with month-over-month growth
CREATE OR REPLACE VIEW dw.vw_monthly_category_sales AS
WITH m AS (
    SELECT d.year_month, p.category,
           sum(f.net_amount) AS revenue,
           sum(f.quantity)   AS units_sold,
           count(DISTINCT f.order_id) AS orders
    FROM dw.fact_sales f
    JOIN dw.dim_date d    ON d.date_key    = f.date_key
    JOIN dw.dim_product p ON p.product_key = f.product_key
    WHERE f.order_status NOT IN ('cancelled', 'returned')
    GROUP BY d.year_month, p.category
)
SELECT year_month, category, revenue, units_sold, orders,
       round(100.0 * (revenue - lag(revenue) OVER w) / NULLIF(lag(revenue) OVER w, 0), 2) AS mom_growth_pct
FROM m
WINDOW w AS (PARTITION BY category ORDER BY year_month);

-- Product performance ranking
CREATE OR REPLACE VIEW dw.vw_top_products AS
SELECT p.product_id, p.product_name, p.category, p.brand, p.rating, p.stock_status,
       sum(f.quantity)                AS units_sold,
       sum(f.net_amount)              AS revenue,
       count(DISTINCT f.order_id)     AS orders,
       rank() OVER (ORDER BY sum(f.net_amount) DESC) AS revenue_rank
FROM dw.fact_sales f
JOIN dw.dim_product p ON p.product_key = f.product_key
WHERE f.order_status NOT IN ('cancelled', 'returned')
GROUP BY p.product_id, p.product_name, p.category, p.brand, p.rating, p.stock_status;

-- Customer lifetime value (aggregated over all SCD2 versions of a customer)
CREATE OR REPLACE VIEW dw.vw_customer_lifetime_value AS
SELECT cur.customer_id, cur.full_name, cur.email, cur.city, cur.country, cur.segment,
       count(DISTINCT f.order_id)        AS total_orders,
       coalesce(sum(f.net_amount), 0)    AS lifetime_revenue,
       round(coalesce(sum(f.net_amount), 0) / NULLIF(count(DISTINCT f.order_id), 0), 2) AS avg_order_value,
       min(d.full_date)                  AS first_order_date,
       max(d.full_date)                  AS last_order_date
FROM dw.dim_customer cur
JOIN dw.dim_customer v    ON v.customer_id = cur.customer_id
LEFT JOIN dw.fact_sales f ON f.customer_key = v.customer_key
                          AND f.order_status NOT IN ('cancelled', 'returned')
LEFT JOIN dw.dim_date d   ON d.date_key = f.date_key
WHERE cur.is_current
GROUP BY cur.customer_id, cur.full_name, cur.email, cur.city, cur.country, cur.segment;

-- Revenue by customer country / segment
CREATE OR REPLACE VIEW dw.vw_sales_by_geography AS
SELECT c.country, c.segment,
       count(DISTINCT c.customer_id) AS customers,
       count(DISTINCT f.order_id)    AS orders,
       sum(f.net_amount)             AS revenue
FROM dw.fact_sales f
JOIN dw.dim_customer c ON c.customer_key = f.customer_key
WHERE f.order_status NOT IN ('cancelled', 'returned')
GROUP BY c.country, c.segment;

-- Payment method mix and order-status funnel
CREATE OR REPLACE VIEW dw.vw_payment_status_summary AS
SELECT f.payment_method, f.order_status,
       count(DISTINCT f.order_id) AS orders,
       sum(f.net_amount)          AS amount
FROM dw.fact_sales f
GROUP BY f.payment_method, f.order_status;

-- Pipeline monitoring: latest runs with their data-quality outcome
CREATE OR REPLACE VIEW etl.vw_run_summary AS
SELECT r.run_id, r.status, r.started_at, r.finished_at,
       r.finished_at - r.started_at                          AS duration,
       r.stats,
       count(q.check_id)                                     AS dq_checks,
       count(q.check_id) FILTER (WHERE NOT q.passed)         AS dq_failed,
       (SELECT count(*) FROM etl.rejected_records x WHERE x.run_id = r.run_id) AS rejected_rows
FROM etl.pipeline_runs r
LEFT JOIN etl.dq_results q ON q.run_id = r.run_id
GROUP BY r.run_id, r.status, r.started_at, r.finished_at, r.stats;
