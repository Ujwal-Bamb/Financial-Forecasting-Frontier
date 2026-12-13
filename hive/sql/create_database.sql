-- Create Hive database for Banking Analytics
CREATE DATABASE IF NOT EXISTS banking_analytics
COMMENT 'Banking customer term-deposit subscription analytics database'
LOCATION '/user/hive/warehouse/banking_analytics.db';

USE banking_analytics;
