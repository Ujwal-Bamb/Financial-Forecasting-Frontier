-- Official HiveQL Scripts for Data Analysis and Management using Hadoop & Hive
-- Dataset: UCI Bank Marketing
-- Source: HDFS /banking_project/raw/bank.csv
-- Execution: HiveServer2 using Beeline

-- 1. Database and External Table Creation
CREATE DATABASE IF NOT EXISTS banking_data;
USE banking_data;

-- Existing external table is retained; no DROP is required.

CREATE EXTERNAL TABLE IF NOT EXISTS client_info (
    age INT,
    job STRING,
    marital STRING,
    education STRING,
    default_status STRING,
    balance INT,
    housing STRING,
    loan STRING,
    contact STRING,
    day INT,
    month STRING,
    duration INT,
    campaign INT,
    pdays INT,
    previous INT,
    poutcome STRING,
    y STRING
)
COMMENT 'Bank Marketing customer dataset stored in HDFS'
ROW FORMAT DELIMITED
FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION '/banking_project/raw/'
TBLPROPERTIES ('skip.header.line.count'='1');

-- 2. Basic Data Exploration
SELECT COUNT(*) AS total_clients FROM client_info;
SELECT * FROM client_info LIMIT 10;

-- 3. Data Filtering and Sorting
SELECT * FROM client_info WHERE marital = 'married' AND loan = 'yes';
SELECT job, marital, balance FROM client_info ORDER BY balance DESC LIMIT 10;

-- 4. Data Aggregation and Grouping
SELECT job, ROUND(AVG(age), 2) AS avg_age
FROM client_info
GROUP BY job
ORDER BY avg_age DESC;

SELECT education, COUNT(*) AS defaulted_clients
FROM client_info
WHERE default_status = 'yes'
GROUP BY education;

-- 5. Complex Queries for Insights
SELECT
    job,
    ROUND(AVG(balance), 2) AS avg_balance,
    ROUND(SUM(CASE WHEN y = 'yes' THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 2) AS subscription_pct
FROM client_info
GROUP BY job
ORDER BY avg_balance DESC
LIMIT 5;

SELECT
    month,
    COUNT(*) AS total_contacts,
    ROUND(SUM(CASE WHEN y = 'yes' THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 2) AS success_rate_pct
FROM client_info
GROUP BY month
ORDER BY total_contacts DESC
LIMIT 1;

-- 6. Correlation Analysis
SELECT ROUND(CORR(age, balance), 4) AS age_balance_corr
FROM client_info;

-- 7. Trend Analysis and Anomaly Detection
-- The dataset has day and month but no year column.
-- Therefore, year-over-year trends cannot be calculated from this dataset.
SELECT month, COUNT(*) AS contacts
FROM client_info
GROUP BY month
ORDER BY contacts DESC;

SELECT
    education,
    ROUND(AVG(balance), 2) AS avg_balance,
    STDDEV_POP(balance) AS std_balance
FROM client_info
GROUP BY education;

-- 8. Advanced Analysis
SELECT
    poutcome,
    COUNT(*) AS total_clients,
    ROUND(SUM(CASE WHEN y = 'yes' THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 2) AS subscription_rate_pct
FROM client_info
GROUP BY poutcome
ORDER BY subscription_rate_pct DESC;

SELECT
    y AS subscription_status,
    ROUND(AVG(duration), 2) AS avg_duration_sec
FROM client_info
GROUP BY y;


