CREATE TABLE gold.region_sales AS

SELECT
    c.region,

    COUNT(f.transaction_sk) AS total_transactions,

    SUM(f.quantity) AS total_quantity,

    SUM(f.amount) AS total_revenue,

    AVG(f.amount) AS average_transaction_value

FROM warehouse.fact_transaction f

JOIN warehouse.dim_customer c
    ON f.customer_sk = c.customer_sk

GROUP BY
    c.region;