-- =====================================================================
-- Sample analytical queries on the star schema / views
-- =====================================================================

-- 1. Monthly KPIs
SELECT d.year_month,
       count(DISTINCT f.order_id)                                   AS orders,
       sum(f.quantity)                                              AS units,
       sum(f.net_amount)                                            AS revenue,
       round(sum(f.net_amount) / count(DISTINCT f.order_id), 2)     AS avg_order_value
FROM dw.fact_sales f
JOIN dw.dim_date d ON d.date_key = f.date_key
WHERE f.order_status NOT IN ('cancelled', 'returned')
GROUP BY d.year_month
ORDER BY d.year_month;

-- 2. Category revenue with month-over-month growth
SELECT * FROM dw.vw_monthly_category_sales ORDER BY year_month, revenue DESC;

-- 3. Top 10 products by revenue
SELECT revenue_rank, product_name, category, brand, units_sold, revenue, rating, stock_status
FROM dw.vw_top_products
WHERE revenue_rank <= 10
ORDER BY revenue_rank;

-- 4. Best customers (lifetime value)
SELECT customer_id, full_name, country, segment, total_orders, lifetime_revenue, avg_order_value
FROM dw.vw_customer_lifetime_value
ORDER BY lifetime_revenue DESC
LIMIT 10;

-- 5. Revenue by country and segment
SELECT country, segment, customers, orders, revenue
FROM dw.vw_sales_by_geography
ORDER BY revenue DESC;

-- 6. Weekend vs weekday sales
SELECT CASE WHEN is_weekend THEN 'weekend' ELSE 'weekday' END AS day_type,
       count(DISTINCT order_id) AS orders, sum(net_amount) AS revenue
FROM dw.vw_sales_detail
WHERE is_revenue
GROUP BY 1;

-- 7. Return / cancellation rate per category
SELECT category,
       round(100.0 * count(*) FILTER (WHERE order_status = 'returned')  / count(*), 2) AS return_rate_pct,
       round(100.0 * count(*) FILTER (WHERE order_status = 'cancelled') / count(*), 2) AS cancel_rate_pct
FROM dw.vw_sales_detail
GROUP BY category
ORDER BY return_rate_pct DESC;

-- 8. SCD Type 2 in action: customers whose city/segment changed, with every version
SELECT customer_id, full_name, city, segment, valid_from, valid_to, is_current
FROM dw.dim_customer
WHERE customer_id IN (SELECT customer_id FROM dw.dim_customer WHERE NOT is_current)
ORDER BY customer_id, valid_from;

-- 9. Sales attributed to the customer's city AT ORDER TIME vs. their current city
SELECT f.order_id, d.full_date, hist.city AS city_at_order_time, cur.city AS current_city
FROM dw.fact_sales f
JOIN dw.dim_date d        ON d.date_key = f.date_key
JOIN dw.dim_customer hist ON hist.customer_key = f.customer_key
JOIN dw.dim_customer cur  ON cur.customer_id = hist.customer_id AND cur.is_current
WHERE hist.city <> cur.city
LIMIT 20;

-- 10. Payment method mix
SELECT payment_method, sum(orders) AS orders, sum(amount) AS amount
FROM dw.vw_payment_status_summary
GROUP BY payment_method
ORDER BY amount DESC;

-- 11. Pipeline monitoring
SELECT run_id, status, duration, dq_checks, dq_failed, rejected_rows FROM etl.vw_run_summary ORDER BY started_at;
SELECT dataset, reject_reasons, count(*) FROM etl.rejected_records GROUP BY 1, 2 ORDER BY 1, 3 DESC;
