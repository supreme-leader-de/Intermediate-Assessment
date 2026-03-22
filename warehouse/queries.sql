SELECT COUNT(*) FROM fact_transactions;

---------------------Monthly Revenue---------------------
SELECT 
    DATE_TRUNC('month', transaction_date) AS month,
    SUM(amount) AS total_revenue
FROM fact_transactions
GROUP BY month
ORDER BY month;


---------------------Top 5 Products by Sales---------------------
SELECT 
    p.product_name,
    SUM(ft.amount) AS total_sales   
FROM fact_transactions ft
JOIN dim_products p ON ft.product_id = p.product_id
GROUP BY p.product_name
ORDER BY total_sales DESC
LIMIT 5;

---------------------Customer Retention Rate---------------------
WITH monthly_customers AS (
    SELECT
        DATE_TRUNC('month', ft.transaction_date) AS month,
        dc.customer_id
    FROM fact_transactions ft
    JOIN dim_customers dc
        ON ft.customer_sk = dc.customer_sk
    GROUP BY month, dc.customer_id
),

retained_customers AS (
    SELECT
        curr.month,
        COUNT(DISTINCT curr.customer_id) AS retained_customers
    FROM monthly_customers curr
    JOIN monthly_customers prev
        ON curr.customer_id = prev.customer_id
        AND curr.month = prev.month + INTERVAL '1 month'
    GROUP BY curr.month
),

total_customers AS (
    SELECT
        month,
        COUNT(DISTINCT customer_id) AS total_customers
    FROM monthly_customers
    GROUP BY month
)

SELECT
    t.month,
    t.total_customers,
    COALESCE(r.retained_customers, 0) AS retained_customers,
    ROUND(
        COALESCE(r.retained_customers, 0) * 100.0 / t.total_customers,
        2
    ) AS retention_rate
FROM total_customers t
LEFT JOIN retained_customers r
    ON t.month = r.month
ORDER BY t.month;

--------------------- Regional Performance---------------------
SELECT 
    c.region,
    SUM(f.amount) AS total_revenue
FROM fact_transactions f
JOIN dim_customers c
    ON f.customer_sk = c.customer_sk
GROUP BY c.region
ORDER BY total_revenue DESC;

