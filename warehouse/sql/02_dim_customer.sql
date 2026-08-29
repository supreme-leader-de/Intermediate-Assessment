CREATE TABLE IF NOT EXISTS warehouse.dim_customer
(
    customer_sk BIGSERIAL PRIMARY KEY,
    customer_id VARCHAR(100) NOT NULL,
    customer_name VARCHAR(255),
    age INTEGER,
    gender VARCHAR(50),
    region VARCHAR(100),
    signup_date DATE,
    valid_from TIMESTAMP NOT NULL,
    valid_to TIMESTAMP,
    is_current BOOLEAN NOT NULL DEFAULT TRUE,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);