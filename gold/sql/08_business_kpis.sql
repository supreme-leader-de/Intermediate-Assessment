CREATE TABLE gold.business_kpis AS

SELECT
    COUNT(f.transaction_sk) AS total_transactions,

    SUM(f.quantity) AS total_quantity,

    SUM(f.amount) AS total_revenue,

    AVG(f.amount) AS average_transaction_value,

    COUNT(DISTINCT f.customer_sk) AS unique_customers,

    COUNT(DISTINCT f.product_sk) AS unique_products

FROM warehouse.fact_transaction f;