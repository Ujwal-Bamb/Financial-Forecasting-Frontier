# Apache Hive Setup

This directory contains the HiveQL DDL and analytical query scripts for the `banking_analytics` database and `bank_customers` external table backed by HDFS (`/banking_project/raw/`).

## Files
- `sql/create_database.sql` — Creates the `banking_analytics` database.
- `sql/create_table.sql` — Creates the external table `bank_customers` with all 17 columns matching `bank.csv` (skipping the CSV header row).
- `sql/analytical_queries.sql` — Runs 10 analytical queries (customer counts, subscription rates, balance by job, marital/education breakdown, age, previous campaign outcome, housing/personal loan distributions).
- `scripts/run_hive_queries.ps1` — Executes all three SQL scripts via Beeline against `bank-hiveserver2` (`jdbc:hive2://localhost:10000`) and saves outputs to `logs/hive_query_outputs.txt`.

## Usage (from Project Root)
Ensure the Hadoop & Hive containers are running and `bank.csv` is uploaded to HDFS, then run:
```powershell
powershell -ExecutionPolicy Bypass -File .\hive\scripts\run_hive_queries.ps1
```

## Web UI
- **HiveServer2 Web UI:** http://localhost:10002
