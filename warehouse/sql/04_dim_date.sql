CREATE TABLE IF NOT EXISTS warehouse.dim_date
(
    date_sk INTEGER PRIMARY KEY,
    full_date DATE NOT NULL,
    day INTEGER,
    month INTEGER,
    month_name VARCHAR(20),
    quarter INTEGER,
    year INTEGER,
    week_of_year INTEGER,
    day_of_week INTEGER,
    day_name VARCHAR(20)
);