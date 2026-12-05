-- =====================================================================
-- 03_views.sql  -  analytical views (T-SQL). Amounts are in BRL (Olist) / USD (Amazon).
-- "Revenue" = item price of orders that were not canceled / unavailable.
-- =====================================================================

-- Flat, BI-friendly sales view: fact + every dimension attribute
CREATE OR ALTER VIEW dw.vw_sales_detail AS
SELECT f.order_id, f.order_item_id,
       d.full_date AS order_date, d.year, d.quarter, d.month_number, d.year_month, d.day_name, d.is_weekend,
       c.customer_unique_id, c.city AS customer_city, c.state AS customer_state,   -- address at order time (SCD2)
       st.state_name AS customer_state_name, st.region AS customer_region,
       p.product_id, p.category, p.weight_g,
       s.seller_id, s.city AS seller_city, s.state AS seller_state,
       f.order_status, f.price, f.freight_value, f.item_total,
       f.payment_type, f.payment_installments, f.review_score,
       f.delivery_days, f.is_delivered, f.is_late,
       CASE WHEN f.order_status IN ('canceled', 'unavailable') THEN 0 ELSE 1 END AS is_revenue
FROM dw.fact_sales f
JOIN dw.dim_date     d ON d.date_key     = f.date_key
JOIN dw.dim_customer c ON c.customer_key = f.customer_key
JOIN dw.dim_product  p ON p.product_key  = f.product_key
JOIN dw.dim_seller   s ON s.seller_key   = f.seller_key
LEFT JOIN dw.dim_state st ON st.state_code = c.state;
GO

-- Monthly KPIs with month-over-month growth
CREATE OR ALTER VIEW dw.vw_monthly_sales AS
WITH m AS (
    SELECT d.year_month,
           COUNT(DISTINCT f.order_id)                         AS orders,
           COUNT(*)                                           AS items,
           COUNT(DISTINCT f.customer_key)                     AS customers,
           SUM(f.price)                                       AS revenue,
           SUM(f.freight_value)                               AS freight,
           SUM(f.item_total)                                  AS gmv
    FROM dw.fact_sales f
    JOIN dw.dim_date d ON d.date_key = f.date_key
    WHERE f.order_status NOT IN ('canceled', 'unavailable')
    GROUP BY d.year_month
)
SELECT year_month, orders, items, customers, revenue, freight, gmv,
       CAST(revenue / NULLIF(orders, 0) AS DECIMAL(12,2))                                        AS avg_order_value,
       CAST(100.0 * (revenue - LAG(revenue) OVER (ORDER BY year_month))
            / NULLIF(LAG(revenue) OVER (ORDER BY year_month), 0) AS DECIMAL(9,2))                AS mom_growth_pct
FROM m;
GO

-- Category performance: revenue, satisfaction and delivery
CREATE OR ALTER VIEW dw.vw_category_performance AS
SELECT p.category,
       COUNT(DISTINCT f.order_id)                                        AS orders,
       COUNT(*)                                                          AS items_sold,
       SUM(f.price)                                                      AS revenue,
       CAST(AVG(f.price) AS DECIMAL(12,2))                               AS avg_item_price,
       CAST(AVG(CAST(f.review_score AS FLOAT)) AS DECIMAL(4,2))          AS avg_review_score,
       CAST(100.0 * SUM(CASE WHEN f.is_late = 1 THEN 1 ELSE 0 END)
            / NULLIF(SUM(CASE WHEN f.is_delivered = 1 THEN 1 ELSE 0 END), 0) AS DECIMAL(5,2)) AS late_delivery_pct,
       RANK() OVER (ORDER BY SUM(f.price) DESC)                          AS revenue_rank
FROM dw.fact_sales f
JOIN dw.dim_product p ON p.product_key = f.product_key
WHERE f.order_status NOT IN ('canceled', 'unavailable')
GROUP BY p.category;
GO

-- Revenue by customer state, enriched with scraped population / HDI (per-capita spend)
CREATE OR ALTER VIEW dw.vw_sales_by_state AS
SELECT c.state, st.state_name, st.region, st.population, st.hdi,
       COUNT(DISTINCT c.customer_unique_id)                              AS customers,
       COUNT(DISTINCT f.order_id)                                        AS orders,
       SUM(f.price)                                                      AS revenue,
       CAST(SUM(f.price) * 1000.0 / NULLIF(st.population, 0) AS DECIMAL(12,2)) AS revenue_per_1000_inhabitants
FROM dw.fact_sales f
JOIN dw.dim_customer c  ON c.customer_key = f.customer_key
LEFT JOIN dw.dim_state st ON st.state_code = c.state
WHERE f.order_status NOT IN ('canceled', 'unavailable')
GROUP BY c.state, st.state_name, st.region, st.population, st.hdi;
GO

-- Delivery performance vs. customer satisfaction (late deliveries -> lower scores)
CREATE OR ALTER VIEW dw.vw_delivery_performance AS
SELECT c.state,
       COUNT(DISTINCT f.order_id)                                         AS delivered_orders,
       CAST(AVG(CAST(f.delivery_days AS FLOAT)) AS DECIMAL(6,1))          AS avg_delivery_days,
       CAST(100.0 * AVG(CAST(f.is_late AS FLOAT)) AS DECIMAL(5,2))        AS late_pct,
       CAST(AVG(CASE WHEN f.is_late = 0 THEN CAST(f.review_score AS FLOAT) END) AS DECIMAL(4,2)) AS score_on_time,
       CAST(AVG(CASE WHEN f.is_late = 1 THEN CAST(f.review_score AS FLOAT) END) AS DECIMAL(4,2)) AS score_late
FROM dw.fact_sales f
JOIN dw.dim_customer c ON c.customer_key = f.customer_key
WHERE f.is_delivered = 1
GROUP BY c.state;
GO

-- Customer lifetime value (all SCD2 versions of a person aggregated)
CREATE OR ALTER VIEW dw.vw_customer_lifetime_value AS
SELECT cur.customer_unique_id, cur.city, cur.state,
       COUNT(DISTINCT f.order_id)                                         AS total_orders,
       COALESCE(SUM(f.price), 0)                                          AS lifetime_revenue,
       CAST(COALESCE(SUM(f.price), 0) / NULLIF(COUNT(DISTINCT f.order_id), 0) AS DECIMAL(12,2)) AS avg_order_value,
       MIN(f.purchase_ts)                                                 AS first_order_at,
       MAX(f.purchase_ts)                                                 AS last_order_at,
       COUNT(DISTINCT v.customer_key)                                     AS address_versions
FROM dw.dim_customer cur
JOIN dw.dim_customer v     ON v.customer_unique_id = cur.customer_unique_id
LEFT JOIN dw.fact_sales f  ON f.customer_key = v.customer_key
                          AND f.order_status NOT IN ('canceled', 'unavailable')
WHERE cur.is_current = 1
GROUP BY cur.customer_unique_id, cur.city, cur.state;
GO

-- Seller ranking
CREATE OR ALTER VIEW dw.vw_top_sellers AS
SELECT s.seller_id, s.city, s.state,
       COUNT(DISTINCT f.order_id)                                AS orders,
       SUM(f.price)                                              AS revenue,
       CAST(AVG(CAST(f.review_score AS FLOAT)) AS DECIMAL(4,2))  AS avg_review_score,
       RANK() OVER (ORDER BY SUM(f.price) DESC)                  AS revenue_rank
FROM dw.fact_sales f
JOIN dw.dim_seller s ON s.seller_key = f.seller_key
WHERE f.order_status NOT IN ('canceled', 'unavailable')
GROUP BY s.seller_id, s.city, s.state;
GO

-- Payment mix
CREATE OR ALTER VIEW dw.vw_payment_mix AS
SELECT payment_type,
       COUNT(DISTINCT order_id)                                      AS orders,
       SUM(price)                                                    AS revenue,
       CAST(AVG(CAST(payment_installments AS FLOAT)) AS DECIMAL(5,2)) AS avg_installments
FROM dw.fact_sales
WHERE order_status NOT IN ('canceled', 'unavailable')
GROUP BY payment_type;
GO

-- Amazon: best rated products (with enough ratings to be meaningful)
CREATE OR ALTER VIEW dw.vw_amazon_top_products AS
SELECT p.parent_asin, p.title, p.store, p.price_usd, p.average_rating, p.rating_number,
       COUNT(r.review_key)                                        AS reviews_loaded,
       CAST(AVG(CAST(r.rating AS FLOAT)) AS DECIMAL(3,2))         AS avg_loaded_rating,
       SUM(CASE WHEN r.verified_purchase = 1 THEN 1 ELSE 0 END)   AS verified_reviews
FROM dw.dim_amazon_product p
LEFT JOIN dw.fact_amazon_review r ON r.amazon_product_key = p.amazon_product_key
WHERE p.rating_number >= 50
GROUP BY p.parent_asin, p.title, p.store, p.price_usd, p.average_rating, p.rating_number;
GO

-- Cross-source benchmark: star-rating distribution of Olist health & beauty orders vs
-- Amazon "All Beauty" reviews (both on a 1-5 scale)
CREATE OR ALTER VIEW dw.vw_rating_benchmark AS
WITH olist AS (
    SELECT CAST(ROUND(f.review_score, 0) AS INT) AS stars, COUNT(DISTINCT f.order_id) AS n
    FROM dw.fact_sales f JOIN dw.dim_product p ON p.product_key = f.product_key
    WHERE p.category IN ('Health Beauty', 'Perfumery') AND f.review_score IS NOT NULL
    GROUP BY CAST(ROUND(f.review_score, 0) AS INT)
), amazon AS (
    SELECT CAST(rating AS INT) AS stars, COUNT(*) AS n FROM dw.fact_amazon_review GROUP BY CAST(rating AS INT)
)
SELECT s.stars,
       CAST(100.0 * COALESCE(o.n, 0) / NULLIF(SUM(COALESCE(o.n, 0)) OVER (), 0) AS DECIMAL(5,2)) AS olist_beauty_pct,
       CAST(100.0 * COALESCE(a.n, 0) / NULLIF(SUM(COALESCE(a.n, 0)) OVER (), 0) AS DECIMAL(5,2)) AS amazon_beauty_pct
FROM (VALUES (1), (2), (3), (4), (5)) AS s(stars)
LEFT JOIN olist  o ON o.stars = s.stars
LEFT JOIN amazon a ON a.stars = s.stars;
GO

-- Pipeline monitoring
CREATE OR ALTER VIEW etl.vw_run_summary AS
SELECT r.run_id, r.status, r.started_at, r.finished_at,
       DATEDIFF(SECOND, r.started_at, r.finished_at)                        AS duration_sec,
       (SELECT COUNT(*) FROM etl.dq_results q WHERE q.run_id = r.run_id)    AS dq_checks,
       (SELECT COUNT(*) FROM etl.dq_results q WHERE q.run_id = r.run_id AND q.passed = 0) AS dq_failed,
       (SELECT COUNT(*) FROM etl.rejected_records x WHERE x.run_id = r.run_id) AS rejected_rows,
       (SELECT COUNT(*) FROM etl.file_registry fr WHERE fr.run_id = r.run_id)  AS files_loaded,
       r.error_message
FROM etl.pipeline_runs r;
GO
