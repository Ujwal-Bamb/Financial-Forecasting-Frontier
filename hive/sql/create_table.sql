-- Create external Hive table over HDFS /banking_project/raw/
USE banking_analytics;

DROP TABLE IF EXISTS bank_customers;

CREATE EXTERNAL TABLE IF NOT EXISTS bank_customers (
    age INT,
    job STRING,
    marital STRING,
    education STRING,
    `default` STRING,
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
COMMENT 'UCI Bank Marketing dataset stored in HDFS /banking_project/raw/'
ROW FORMAT DELIMITED
FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION '/banking_project/raw/'
TBLPROPERTIES ('skip.header.line.count'='1');
