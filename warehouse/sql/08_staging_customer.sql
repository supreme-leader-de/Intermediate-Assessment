CREATE TABLE IF NOT EXISTS staging.customers
(
    customer_id BIGINT,
    name VARCHAR(255),
    region VARCHAR(100),
    signup_date VARCHAR(50),
    is_current BOOLEAN,
    effective_from VARCHAR(50),
    effective_to VARCHAR(50)
);