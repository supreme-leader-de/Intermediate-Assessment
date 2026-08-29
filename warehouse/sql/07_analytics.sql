--MONTHLY REVENUE --
SELECT
    d.year,
    d.month,
    d.month_name,
    SUM(f.amount) AS monthly_revenue
FROM warehouse.fact_transaction f
JOIN warehouse.dim_date d
    ON f.date_sk = d.date_sk
GROUP BY
    d.year,
    d.month,
    d.month_name
ORDER BY
    d.year,
    d.month;

--TOP PRODUCTS --
SELECT
    p.product_id,
    p.product_name,
    SUM(f.amount) AS revenue
FROM warehouse.fact_transaction f
JOIN warehouse.dim_product p
    ON f.product_sk = p.product_sk
GROUP BY
    p.product_id,
    p.product_name
ORDER BY
    revenue DESC
LIMIT 10;

--REGIONAL PERFORMANCE --
SELECT
    c.region,
    COUNT(*) AS transaction_count,
    SUM(f.amount) AS revenue,
    AVG(f.amount) AS average_transaction_value
FROM warehouse.fact_transaction f
JOIN warehouse.dim_customer c
    ON f.customer_sk = c.customer_sk
GROUP BY
    c.region
ORDER BY
    revenue DESC;

-- CUSTOMER REVENUE RANKING --
SELECT
    c.customer_id,
    c.customer_name,
    SUM(f.amount) AS revenue,

    RANK() OVER (
        ORDER BY SUM(f.amount) DESC
    ) AS revenue_rank

FROM warehouse.fact_transaction f

JOIN warehouse.dim_customer c
    ON f.customer_sk = c.customer_sk

GROUP BY
    c.customer_id,
    c.customer_name;