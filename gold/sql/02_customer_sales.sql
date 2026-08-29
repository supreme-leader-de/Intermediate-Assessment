CREATE TABLE gold.customer_sales AS

SELECT
    c.customer_id,
    c.customer_name,
    c.region,

    COUNT(f.transaction_sk) AS total_transactions,

    SUM(f.quantity) AS total_quantity,

    SUM(f.amount) AS total_spent,

    AVG(f.amount) AS average_transaction_value,

    MIN(d.full_date) AS first_purchase_date,

    MAX(d.full_date) AS last_purchase_date

FROM warehouse.fact_transaction f

JOIN warehouse.dim_customer c
    ON f.customer_sk = c.customer_sk

JOIN warehouse.dim_date d
    ON f.date_sk = d.date_sk

GROUP BY
    c.customer_id,
    c.customer_name,
    c.region;