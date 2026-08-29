INSERT INTO warehouse.dim_customer
(
    customer_id,
    customer_name,
    region,
    signup_date,
    valid_from,
    valid_to,
    is_current
)
SELECT
    customer_id,
    name,
    region,

    CASE
        WHEN LOWER(TRIM(signup_date)) IN ('unknown', '', 'null')
            THEN NULL
        ELSE signup_date::DATE
    END,

    CASE
        WHEN LOWER(TRIM(effective_from)) IN ('unknown', '', 'null')
            THEN NULL
        ELSE effective_from::TIMESTAMP
    END,

    CASE
        WHEN LOWER(TRIM(effective_to)) IN ('unknown', '', 'null')
            THEN NULL
        ELSE effective_to::TIMESTAMP
    END,

    is_current

FROM staging.customers;