INSERT INTO warehouse.fact_transaction
(
    transaction_id,
    customer_sk,
    product_sk,
    date_sk,
    quantity,
    amount
)
SELECT
    t.transaction_id,
    c.customer_sk,
    p.product_sk,
    d.date_sk,
    1 AS quantity,
    t.amount

FROM staging.transactions t

LEFT JOIN warehouse.dim_customer c
    ON t.customer_id::BIGINT = c.customer_id
    AND c.is_current = TRUE

LEFT JOIN warehouse.dim_product p
    ON t.product_id::BIGINT = p.product_id

LEFT JOIN warehouse.dim_date d
    ON t.transaction_date::DATE = d.full_date

ON CONFLICT (transaction_id)
DO NOTHING;