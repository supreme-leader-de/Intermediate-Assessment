CREATE TABLE gold.monthly_sales AS

SELECT
    d.year,
    d.month,
    d.month_name,

    COUNT(f.transaction_sk) AS total_transactions,

    SUM(f.quantity) AS total_quantity,

    SUM(f.amount) AS total_revenue,

    AVG(f.amount) AS average_transaction_value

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