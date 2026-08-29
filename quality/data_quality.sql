-- Fact duplicate --
SELECT
    transaction_id,
    COUNT(*) AS duplicate_count
FROM warehouse.fact_transaction
GROUP BY transaction_id
HAVING COUNT(*) > 1;

-- NULL customer --
SELECT COUNT(*) AS null_customer_keys
FROM warehouse.fact_transaction
WHERE customer_sk IS NULL;

-- NULL product --
SELECT COUNT(*) AS null_product_keys
FROM warehouse.fact_transaction
WHERE product_sk IS NULL;

-- NULL date --
SELECT COUNT(*) AS null_date_keys
FROM warehouse.fact_transaction
WHERE date_sk IS NULL;

-- Negative amount --
SELECT COUNT(*) AS invalid_amounts
FROM warehouse.fact_transaction
WHERE amount < 0;

-- Invalid quantity --
SELECT COUNT(*) AS invalid_quantity
FROM warehouse.fact_transaction
WHERE quantity <= 0;
