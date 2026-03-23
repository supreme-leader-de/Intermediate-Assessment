-- Analytical Queries for Warehouse dim_customer, dim_product, fact_transactions
-- 1) Monthly Revenue
SELECT
    DATE_TRUNC('month', transaction_date)::date AS month,
    ROUND(SUM(amount)::numeric, 2) AS monthly_revenue,
    COUNT(*) AS transaction_count
FROM fact_transactions
GROUP BY 1
ORDER BY 1;


-- 2) Top Products (Top 10 by revenue)
SELECT
    p.product_id,
    p.product_name,
    p.category,
    ROUND(SUM(f.amount)::numeric, 2) AS total_revenue,
    COUNT(*) AS transaction_count
FROM fact_transactions f
JOIN dim_product p ON p.product_id = f.product_id
GROUP BY 1, 2, 3
ORDER BY total_revenue DESC
LIMIT 10;


-- 3) Regional Performance (using current customer dimension records)
SELECT
    c.region,
    ROUND(SUM(f.amount)::numeric, 2) AS total_revenue,
    COUNT(DISTINCT f.customer_id) AS unique_customers,
    COUNT(*) AS transaction_count
FROM fact_transactions f
JOIN dim_customer c
  ON c.customer_id = f.customer_id
 AND c.is_current = TRUE
GROUP BY 1
ORDER BY total_revenue DESC;


-- 4) Customer Retention (month-over-month)
WITH monthly_activity AS (
    SELECT
        customer_id,
        DATE_TRUNC('month', transaction_date)::date AS month
    FROM fact_transactions
    GROUP BY 1, 2
),
lagged AS (
    SELECT
        customer_id,
        month,
        LAG(month) OVER (PARTITION BY customer_id ORDER BY month) AS prev_month
    FROM monthly_activity
)
SELECT
    month,
    COUNT(*) AS active_customers,
    COUNT(*) FILTER (
        WHERE prev_month = (month - INTERVAL '1 month')::date
    ) AS retained_customers,
    ROUND(
        100.0 * COUNT(*) FILTER (
            WHERE prev_month = (month - INTERVAL '1 month')::date
        ) / NULLIF(COUNT(*), 0),
        2
    ) AS retention_rate_pct
FROM lagged
GROUP BY month
ORDER BY month;
