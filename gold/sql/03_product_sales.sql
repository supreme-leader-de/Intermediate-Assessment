CREATE TABLE gold.product_sales AS

SELECT
    p.product_id,
    p.product_name,
    p.category,

    COUNT(f.transaction_sk) AS total_transactions,

    SUM(f.quantity) AS total_quantity,

    SUM(f.amount) AS total_revenue,

    AVG(f.amount) AS average_transaction_value

FROM warehouse.fact_transaction f

JOIN warehouse.dim_product p
    ON f.product_sk = p.product_sk

GROUP BY
    p.product_id,
    p.product_name,
    p.category;