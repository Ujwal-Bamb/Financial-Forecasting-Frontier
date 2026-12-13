-- Analytical HiveQL Queries for Banking Customer Term-Deposit Subscription
USE banking_analytics;

-- 1. Total customer count
SELECT COUNT(*) AS total_customers
FROM bank_customers;

-- 2. Subscription yes/no count
SELECT y AS subscription_status, COUNT(*) AS customer_count
FROM bank_customers
GROUP BY y
ORDER BY customer_count DESC;

-- 3. Subscription percentage
SELECT
    y AS subscription_status,
    COUNT(*) AS customer_count,
    ROUND((COUNT(*) * 100.0) / SUM(COUNT(*)) OVER(), 2) AS percentage
FROM bank_customers
GROUP BY y
ORDER BY customer_count DESC;

-- 4. Average balance by job
SELECT
    job,
    COUNT(*) AS customer_count,
    ROUND(AVG(balance), 2) AS avg_balance
FROM bank_customers
GROUP BY job
ORDER BY avg_balance DESC;

-- 5. Subscription by marital status
SELECT
    marital,
    y AS subscription_status,
    COUNT(*) AS customer_count
FROM bank_customers
GROUP BY marital, y
ORDER BY marital, y;

-- 6. Subscription by education
SELECT
    education,
    y AS subscription_status,
    COUNT(*) AS customer_count
FROM bank_customers
GROUP BY education, y
ORDER BY education, y;

-- 7. Average age by subscription
SELECT
    y AS subscription_status,
    ROUND(AVG(age), 2) AS avg_age,
    MIN(age) AS min_age,
    MAX(age) AS max_age
FROM bank_customers
GROUP BY y;

-- 8. Previous campaign outcome distribution
SELECT
    poutcome,
    COUNT(*) AS customer_count,
    ROUND((COUNT(*) * 100.0) / SUM(COUNT(*)) OVER(), 2) AS percentage
FROM bank_customers
GROUP BY poutcome
ORDER BY customer_count DESC;

-- 9. Housing loan distribution
SELECT
    housing,
    COUNT(*) AS customer_count,
    ROUND((COUNT(*) * 100.0) / SUM(COUNT(*)) OVER(), 2) AS percentage
FROM bank_customers
GROUP BY housing
ORDER BY customer_count DESC;

-- 10. Personal loan distribution
SELECT
    loan,
    COUNT(*) AS customer_count,
    ROUND((COUNT(*) * 100.0) / SUM(COUNT(*)) OVER(), 2) AS percentage
FROM bank_customers
GROUP BY loan
ORDER BY customer_count DESC;
