CREATE TABLE gold.top_products AS

SELECT
    product_id,
    product_name,
    category,
    total_transactions,
    total_quantity,
    total_revenue,

    RANK() OVER (
        ORDER BY total_revenue DESC
    ) AS product_rank

FROM gold.product_sales;