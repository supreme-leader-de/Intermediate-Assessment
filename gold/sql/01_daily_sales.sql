CREATE TABLE gold.daily_sales AS

SELECT
    d.full_date,
    d.year,
    d.month,
    d.month_name,
    d.quarter,

    COUNT(f.transaction_sk) AS total_transactions,

    SUM(f.quantity) AS total_quantity,

    SUM(f.amount) AS total_revenue,

    AVG(f.amount) AS average_transaction_value

FROM warehouse.fact_transaction f

JOIN warehouse.dim_date d
    ON f.date_sk = d.date_sk

GROUP BY
    d.full_date,
    d.year,
    d.month,
    d.month_name,
    d.quarter;