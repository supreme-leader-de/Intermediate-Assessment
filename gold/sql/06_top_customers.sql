CREATE TABLE gold.top_customers AS

SELECT
    customer_id,
    customer_name,
    region,
    total_transactions,
    total_spent,
    average_transaction_value,

    RANK() OVER (
        ORDER BY total_spent DESC
    ) AS customer_rank

FROM gold.customer_sales;