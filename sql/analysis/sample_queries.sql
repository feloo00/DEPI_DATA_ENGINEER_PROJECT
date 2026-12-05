-- =====================================================================
-- Sample analytical queries on the SQL Server warehouse (T-SQL)
-- Run in SSMS / Azure Data Studio against localhost,14330  database ecommerce_dw
-- Amounts: Olist = BRL, Amazon = USD
-- =====================================================================
USE ecommerce_dw;
GO

-- 1. Monthly KPIs with month-over-month growth
SELECT year_month, orders, items, customers, revenue, avg_order_value, mom_growth_pct
FROM dw.vw_monthly_sales
ORDER BY year_month;

-- 2. Top 10 categories by revenue, with satisfaction and late-delivery rate
SELECT TOP (10) revenue_rank, category, orders, revenue, avg_item_price, avg_review_score, late_delivery_pct
FROM dw.vw_category_performance
ORDER BY revenue_rank;

-- 3. Revenue per state, normalised by the population scraped from Wikipedia
SELECT state, state_name, region, customers, revenue, population, hdi, revenue_per_1000_inhabitants
FROM dw.vw_sales_by_state
ORDER BY revenue_per_1000_inhabitants DESC;

-- 4. Revenue per region and year
SELECT customer_region, year, COUNT(DISTINCT order_id) AS orders, SUM(price) AS revenue
FROM dw.vw_sales_detail
WHERE is_revenue = 1
GROUP BY customer_region, year
ORDER BY year, revenue DESC;

-- 5. Do late deliveries hurt review scores?
SELECT state, delivered_orders, avg_delivery_days, late_pct, score_on_time, score_late,
       score_on_time - score_late AS score_drop
FROM dw.vw_delivery_performance
WHERE delivered_orders >= 100
ORDER BY late_pct DESC;

-- 6. Best customers (lifetime value over all their address versions)
SELECT TOP (10) customer_unique_id, city, state, total_orders, lifetime_revenue, avg_order_value,
       first_order_at, last_order_at, address_versions
FROM dw.vw_customer_lifetime_value
ORDER BY lifetime_revenue DESC;

-- 7. Repeat-purchase rate
SELECT CAST(100.0 * SUM(CASE WHEN total_orders > 1 THEN 1 ELSE 0 END) / COUNT(*) AS DECIMAL(5,2)) AS repeat_customer_pct
FROM dw.vw_customer_lifetime_value
WHERE total_orders > 0;

-- 8. Top 10 sellers
SELECT TOP (10) revenue_rank, seller_id, city, state, orders, revenue, avg_review_score
FROM dw.vw_top_sellers
ORDER BY revenue_rank;

-- 9. Payment mix
SELECT payment_type, orders, revenue, avg_installments,
       CAST(100.0 * orders / SUM(orders) OVER () AS DECIMAL(5,2)) AS share_pct
FROM dw.vw_payment_mix
ORDER BY orders DESC;

-- 10. Weekday vs. weekend
SELECT CASE WHEN is_weekend = 1 THEN 'weekend' ELSE 'weekday' END AS day_type,
       COUNT(DISTINCT order_id) AS orders, SUM(price) AS revenue
FROM dw.vw_sales_detail
WHERE is_revenue = 1
GROUP BY CASE WHEN is_weekend = 1 THEN 'weekend' ELSE 'weekday' END;

-- 11. SCD Type 2 in action: people who moved, with every address version
SELECT c.customer_unique_id, c.zip_code_prefix, c.city, c.state, c.valid_from, c.valid_to, c.is_current
FROM dw.dim_customer c
WHERE c.customer_unique_id IN (SELECT customer_unique_id FROM dw.dim_customer WHERE is_current = 0)
ORDER BY c.customer_unique_id, c.valid_from;

-- 12. Each sale keeps the address valid AT PURCHASE TIME (not the current one)
SELECT TOP (20) f.order_id, f.purchase_ts, hist.city AS city_at_purchase, cur.city AS current_city
FROM dw.fact_sales f
JOIN dw.dim_customer hist ON hist.customer_key = f.customer_key
JOIN dw.dim_customer cur  ON cur.customer_unique_id = hist.customer_unique_id AND cur.is_current = 1
WHERE hist.customer_key <> cur.customer_key
ORDER BY f.purchase_ts;

-- 13. Amazon: best rated beauty products with many ratings
SELECT TOP (15) parent_asin, title, store, price_usd, average_rating, rating_number,
       reviews_loaded, avg_loaded_rating, verified_reviews
FROM dw.vw_amazon_top_products
ORDER BY average_rating DESC, rating_number DESC;

-- 14. Cross-source benchmark: Olist health & beauty vs. Amazon beauty star distribution
SELECT stars, olist_beauty_pct, amazon_beauty_pct
FROM dw.vw_rating_benchmark
ORDER BY stars;

-- 15. Amazon reviews per year and share of verified purchases
SELECT d.year, COUNT(*) AS reviews,
       CAST(AVG(CAST(r.rating AS FLOAT)) AS DECIMAL(3,2)) AS avg_rating,
       CAST(100.0 * AVG(CAST(r.verified_purchase AS FLOAT)) AS DECIMAL(5,2)) AS verified_pct
FROM dw.fact_amazon_review r
JOIN dw.dim_date d ON d.date_key = r.date_key
GROUP BY d.year
ORDER BY d.year;

-- 16. Pipeline monitoring
SELECT run_id, status, started_at, duration_sec, files_loaded, dq_checks, dq_failed, rejected_rows
FROM etl.vw_run_summary
ORDER BY started_at;

SELECT dataset, reject_reasons, COUNT(*) AS rows_rejected
FROM etl.rejected_records
GROUP BY dataset, reject_reasons
ORDER BY dataset, rows_rejected DESC;

SELECT run_id, check_name, severity, passed, observed_value
FROM etl.dq_results
WHERE passed = 0;
