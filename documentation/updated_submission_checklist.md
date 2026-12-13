# Updated Capstone Submission Checklist

**Project:** Financial Forecasting Frontier: Distributed ML  
**Date:** 2026-12-11

| Part | Deliverable / Requirement | Status | Evidence |
| :--- | :--- | :--- | :--- |
| **Part 1** | Environment audit & dataset validation | **COMPLETE** | `documentation/environment_audit.md`, `documentation/dataset_validation.md` |
| **Part 1** | 5 Python MapReduce scripts (`mr1`–`mr5`) | **PARTIAL** | `hadoop/mapreduce/*.py` (tested locally; YARN/HDFS run pending) |
| **Part 1** | HDFS upload & Hive (`banking_data.client_info`) execution | **BLOCKED / NOT VERIFIED** | Configs & `hive/sql/official_hive_queries.sql` ready; Docker containers not started |
| **Part 2** | Spark EDA notebook + 15 official EDA tasks | **COMPLETE** | `spark/notebooks/banking_spark_eda.ipynb`, `spark/scripts/official_spark_eda_tasks.py`, `spark/outputs/` |
| **Part 3** | Spark MLlib pipelines, tuning, evaluation & hypothesis tests | **COMPLETE** | `banking_ml.ipynb`, `banking_ml_submission.ipynb`, `machine_learning/outputs/` |
| **Part 3** | Native binary `PipelineModel` persistence | **BLOCKED** | `WINDOWS_NATIVEIO_BLOCKED`; `predict_customer.py` uses reconstructed LR |
| **Part 4** | Synthetic transaction stream (`generate_transactions.py`, `banking_streaming_demo.ipynb`) | **COMPLETE** | `data/streaming/incoming/`, `streaming/outputs/` |
| **Part 4** | `bank.csv` chunk simulation, per-record ML predictions & windows | **PARTIAL** | `streaming/scripts/bank_chunk_stream_simulator.py` (batch-simulated; live `readStream` blocked on Windows) |
| **Part 5** | Partitioning, performance benchmarks, partitioned ML, `psutil` monitoring & concurrent tasks | **COMPLETE** | `partition_analysis.py`, `performance_comparison.py`, `official_parallelism_tasks.py`, `data_parallelism_experiment.ipynb` |
| **Docs** | Gap audit, pending tasks, final report, architecture, reflection, presentation | **COMPLETE** | `documentation/`, `presentation/`, `README.md` |
| **Manual** | Fill reflection, add screenshots to `.docx` copies, record 15+ min video, upload & submit | **MANUAL** | Student action required |
