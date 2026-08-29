SELECT
    s.customer_id,
    d.customer_sk,
    d.region AS old_region,
    s.region AS new_region,
    d.customer_name AS old_name,
    s.name AS new_name,
    d.signup_date AS old_signup_date,
    s.signup_date::DATE AS new_signup_date
FROM staging.customers s
JOIN warehouse.dim_customer d
    ON s.customer_id = d.customer_id
WHERE d.is_current = TRUE
AND (
    d.customer_name IS DISTINCT FROM s.name
    OR d.region IS DISTINCT FROM s.region
    OR d.signup_date IS DISTINCT FROM s.signup_date::DATE
);