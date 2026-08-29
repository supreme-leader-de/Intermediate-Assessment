SELECT
    COUNT(*) AS total_days,
    SUM(total_transactions) AS total_transactions,
    SUM(total_quantity) AS total_quantity,
    SUM(total_revenue) AS total_revenue
FROM gold.daily_sales;

---------------------------------------------------
SELECT *
FROM gold.business_kpis;

---------------------------------------------------
SELECT COUNT(*) AS fact_count
FROM warehouse.fact_transaction;

---------------------------------------------------
SELECT total_transactions
FROM gold.business_kpis;