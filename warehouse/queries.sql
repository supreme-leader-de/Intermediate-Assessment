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
WITH customer_monthly_presence AS (
    SELECT
        dc.customer_id,
        DATE_TRUNC('month', ft.transaction_date)::date AS activity_month
    FROM fact_transactions ft
    JOIN dim_customers dc
        ON ft.customer_sk = dc.customer_sk
    GROUP BY dc.customer_id, activity_month
),

customer_month_shift AS (
    SELECT
        customer_id,
        activity_month,
        LAG(activity_month) OVER (
            PARTITION BY customer_id
            ORDER BY activity_month
        ) AS previous_activity_month
    FROM customer_monthly_presence
)

SELECT
    activity_month AS month,
    COUNT(*) AS active_customer_count,

    COUNT(*) FILTER (
        WHERE previous_activity_month = (activity_month - INTERVAL '1 month')::date
    ) AS retained_customer_count,

    ROUND(
        100.0 * COUNT(*) FILTER (
            WHERE previous_activity_month = (activity_month - INTERVAL '1 month')::date
        ) / NULLIF(COUNT(*), 0),
        2
    ) AS retention_percentage

FROM customer_month_shift
GROUP BY activity_month
ORDER BY activity_month;
--------------------- Regional Performance---------------------
SELECT 
    c.region,
    SUM(f.amount) AS total_revenue
FROM fact_transactions f
JOIN dim_customers c
    ON f.customer_sk = c.customer_sk
GROUP BY c.region
ORDER BY total_revenue DESC;

