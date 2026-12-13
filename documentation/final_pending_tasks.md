# Final Pending Tasks

**Project:** Financial Forecasting Frontier: Distributed ML  
**Date:** 2026-12-11

---

## 1. Environment-Blocked Technical Tasks (Windows Host)
1. **Hadoop HDFS & Hive Execution (Part 1):**
   - Pull `apache/hive:4.0.0`, start Docker Compose (`.\hadoop\scripts\start_hadoop.ps1`), upload `bank.csv` (`.\hadoop\scripts\upload_bank_data.ps1`), run `hadoop/mapreduce/mr1..mr5` via Hadoop Streaming, and execute `hive/sql/official_hive_queries.sql` via Beeline.
2. **Native Spark Binary `PipelineModel` Save/Load (Part 3):**
   - Configure official Hadoop `winutils.exe` + `hadoop.dll` under `HADOOP_HOME` on Windows (or run `banking_ml.ipynb` inside Linux/Docker) to persist and independently load `spark_pipeline_model/`.
3. **Live Spark Structured Streaming File Source & Checkpointing (Part 4):**
   - Run `streaming/scripts/streaming_processor.py` inside Linux/Docker (or Windows with `winutils.exe` + `hadoop.dll`) to verify live `readStream` + `checkpointLocation`.

## 2. Dataset Schema Limitations (Cannot Be Derived from `bank.csv`)
- **Year-over-Year Trend & Yearly Balance Anomaly (Hive):** `bank.csv` contains `day` and `month` only (no `year` column).
- **Numeric Loan Amounts by Age Group (Parallelism):** `bank.csv` contains binary `housing` and `loan` (`yes`/`no`) flags, not loan dollar amounts.

## 3. Student Manual Submission Tasks
- [ ] Fill `[YOUR INPUT HERE]` in `documentation/project_reflection.md`.
- [ ] Copy answers, code snippets, and genuine screenshots from the executed notebooks/outputs into copies of the 5 official `.docx` submission templates as required by the Almabetter submission guidelines.
- [ ] Record a 15+ minute presentation using `presentation/presentation_script.md`.
- [ ] Upload deliverables to Google Drive, configure sharing, and submit on the Almabetter portal.
