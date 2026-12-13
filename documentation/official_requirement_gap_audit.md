# Official Requirement-by-Requirement Gap Audit

**Project:** Financial Forecasting Frontier: Distributed ML  
**Audit Date:** 2026-12-11  
**Allowed Statuses:** `COMPLETE` | `PARTIAL` | `NOT IMPLEMENTED` | `BLOCKED` | `NOT VERIFIED`

---

## Summary Counts (Across 45 Official Requirements)

- **COMPLETE:** `29`
- **PARTIAL:** `11`
- **NOT IMPLEMENTED:** `0`
- **BLOCKED:** `2`
- **NOT VERIFIED:** `3`
- **Total:** `45`

---

## Part 1: Hadoop and Hive (`Data Analysis and Management using Hadoop & Hive.docx`)

| # | Requirement | Existing File / Section | Implementation Status | Execution Status | Evidence / Output Location | Missing Work | Recommended Action |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| 1.1 | HDFS directory `/banking_project/raw/` & `bank.csv` upload | `hadoop/scripts/upload_bank_data.ps1`, `hadoop/configuration/docker-compose.yml` | Implemented | **BLOCKED** | `hadoop/scripts/upload_bank_data.ps1` | Containers not started (`apache/hive:4.0.0` not pulled) | Pull `apache/hive:4.0.0`, run `start_hadoop.ps1` & `upload_bank_data.ps1` |
| 1.2 | MapReduce 1: Average balance by job | `hadoop/mapreduce/mr1_avg_balance_by_job.py` | Implemented | **PARTIAL** | Local Python streaming test (`admin.: 1226.74`, `management: 1766.93`) | Not executed on Hadoop YARN/HDFS | Run via `hadoop-streaming` jar once HDFS/YARN is up |
| 1.3 | MapReduce 2: Housing loan count per education | `hadoop/mapreduce/mr2_housing_by_education.py` | Implemented | **PARTIAL** | Local Python streaming test (`primary\|no: 295`, `secondary\|yes: 1430`) | Not executed on Hadoop YARN/HDFS | Run via `hadoop-streaming` jar once HDFS/YARN is up |
| 1.4 | MapReduce 3: Monthly contacts & `y` subscription | `hadoop/mapreduce/mr3_monthly_subscription.py` | Implemented | **PARTIAL** | Local Python streaming test (`apr\|no: 237`, `apr\|yes: 56`) | Not executed on Hadoop YARN/HDFS | Run via `hadoop-streaming` jar once HDFS/YARN is up |
| 1.5 | MapReduce 4: Avg contact duration by `poutcome` | `hadoop/mapreduce/mr4_avg_duration_by_poutcome.py` | Implemented | **PARTIAL** | Local Python streaming test (`success: 338.64`, `failure: 254.38`) | Not executed on Hadoop YARN/HDFS | Run via `hadoop-streaming` jar once HDFS/YARN is up |
| 1.6 | MapReduce 5: Age vs balance relationship | `hadoop/mapreduce/mr5_age_vs_balance.py` | Implemented | **PARTIAL** | Local Python streaming test (`<30: 1058.10`, `30-60: 1426.88`, `>60: 2676.35`) | Not executed on Hadoop YARN/HDFS | Run via `hadoop-streaming` jar once HDFS/YARN is up |
| 1.7 | Hive DB `banking_data`, table `client_info`, data load | `hive/sql/official_hive_queries.sql` (also `banking_analytics.bank_customers`) | Implemented | **NOT VERIFIED** | `hive/sql/official_hive_queries.sql` | Not executed against HiveServer2 | Start `bank-hiveserver2` and run via Beeline |
| 1.8 | Hive Basic, Filtering, Aggregation, Complex, Correlation & Advanced queries | `hive/sql/official_hive_queries.sql` | Implemented | **NOT VERIFIED** | `hive/sql/official_hive_queries.sql` | Not executed against HiveServer2 | Execute via Beeline and save outputs |
| 1.9 | Hive Trend (YoY contacts) & Anomaly (yearly balance by education) | `hive/sql/official_hive_queries.sql` | **PARTIAL** | **NOT VERIFIED** | `hive/sql/official_hive_queries.sql` | `bank.csv` has **no `year` column** (only `day` and `month`); monthly/education proxies provided | Document schema limitation in submission doc |

---

## Part 2: Spark EDA (`Exploratory Data Analysis (EDA) with Spark.docx`)

| # | Requirement | Existing File / Section | Implementation Status | Execution Status | Evidence / Output Location | Missing Work | Recommended Action |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| 2.1 | Load `bank.csv`, show rows, schema & numerical summary | `spark/notebooks/banking_spark_eda.ipynb` (Cells 3, 5, 9) | Implemented | **COMPLETE** | `banking_spark_eda.ipynb` (`4,521` rows × `17` cols) | None | None |
| 2.2 | Filter clients with `balance > 1000` | `spark/scripts/official_spark_eda_tasks.py` | Implemented | **COMPLETE** | `spark/outputs/official_eda_results.txt` (`1,481 / 4,521`) | None | None |
| 2.3 | Extract month & create `quarter` column | `spark/scripts/official_spark_eda_tasks.py` | Implemented | **COMPLETE** | `spark/outputs/official_eda_results.txt` (`Q1:419, Q2:2222, Q3:1391, Q4:489`) | None | None |
| 2.4 | GroupBy `job`: average balance & median age | `spark/scripts/official_spark_eda_tasks.py` | Implemented | **COMPLETE** | `spark/outputs/official_eda_results.txt` (`retired: 2319.19, median 59`) | None | None |
| 2.5 | Total clients per marital status who subscribed | `spark/notebooks/banking_spark_eda.ipynb` (Cell 13) | Implemented | **COMPLETE** | `banking_spark_eda.ipynb` (`married: 277, single: 167, divorced: 77`) | None | None |
| 2.6 | UDF `age_group` (`<30`, `30-60`, `>60`) | `spark/scripts/official_spark_eda_tasks.py` | Implemented | **COMPLETE** | `spark/outputs/official_eda_results.txt` | None | None |
| 2.7 | Subscription rate (%) by education level | `spark/notebooks/banking_spark_eda.ipynb` (Cell 13) | Implemented | **COMPLETE** | `banking_spark_eda.ipynb` (`tertiary: 14.30%`) | None | None |
| 2.8 | Top 3 professions with highest loan default rate | `spark/scripts/official_spark_eda_tasks.py` | Implemented | **COMPLETE** | `spark/outputs/official_eda_results.txt` | None | None |
| 2.9 | Concatenate `job_marital` & uppercase `contact` | `spark/scripts/official_spark_eda_tasks.py` | Implemented | **COMPLETE** | `spark/outputs/official_eda_results.txt` | None | None |
| 2.10 | Convert to Pandas & bar plot count by job type | `spark/scripts/official_spark_eda_tasks.py` | Implemented | **COMPLETE** | `spark/outputs/06_official_eda_charts.png` | None | None |
| 2.11 | Month with highest contacts & success rate; avg duration by `y` | `spark/notebooks/banking_spark_eda.ipynb` (Cells 16, 18) | Implemented | **COMPLETE** | `banking_spark_eda.ipynb` (`may: 1398, 6.65%`; `yes: 552.74s`) | None | None |
| 2.12 | Correlation between `age` and `balance` | `spark/scripts/official_spark_eda_tasks.py` & `05_numerical_correlation.png` | Implemented | **COMPLETE** | `spark/outputs/official_eda_results.txt` | None | None |
| 2.13 | Proportion with/without credit default + count visualization | `spark/scripts/official_spark_eda_tasks.py` | Implemented | **COMPLETE** | `spark/outputs/06_official_eda_charts.png` | None | None |
| 2.14 | Contact method analysis (success rate by `contact`) | `spark/scripts/official_spark_eda_tasks.py` | Implemented | **COMPLETE** | `spark/outputs/official_eda_results.txt` | None | None |
| 2.15 | Spark SQL `CREATE TEMPORARY VIEW` query | `spark/scripts/official_spark_eda_tasks.py` | Implemented | **COMPLETE** | `spark/outputs/official_eda_results.txt` | None | None |

---

## Part 3: Spark ML (`Predictive Modeling for Banking Trends.docx`)

| # | Requirement | Existing File / Section | Implementation Status | Execution Status | Evidence / Output Location | Missing Work | Recommended Action |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| 3.1 | Load `bank.csv`, EDA, schema & first rows | `banking_ml.ipynb` & `banking_ml_submission.ipynb` | Implemented | **COMPLETE** | Executed notebooks | None | None |
| 3.2 | Handle missing values (`Imputer` + null checks) | `data_preprocessing.py` & `banking_ml.ipynb` | Implemented | **COMPLETE** | `data/processed/bank_cleaned/` | None | None |
| 3.3 | Handle outliers | `banking_spark_eda.ipynb` (IQR) & `data_preprocessing.py` | **PARTIAL** | **PARTIAL** | IQR outliers quantified in `eda_findings.md`; raw values retained intentionally for trees/scaling | No winsorization/clipping applied | Documented rationale in `model_evaluation.md` |
| 3.4 | Categorical encoding (`StringIndexer`, `OneHotEncoder`) | `banking_ml.ipynb` (Cell 6) | Implemented | **COMPLETE** | `banking_ml.ipynb` | None | None |
| 3.5 | Feature vector (`VectorAssembler`) | `banking_ml.ipynb` (Cell 6) | Implemented | **COMPLETE** | `banking_ml.ipynb` | None | None |
| 3.6 | Classification models, train/test split & training | `banking_ml.ipynb` (LR, DT, RF) | Implemented | **COMPLETE** | `machine_learning/outputs/model_comparison.csv` | None | None |
| 3.7 | Model evaluation on test dataset | `banking_ml.ipynb` & `model_evaluation.md` | Implemented | **COMPLETE** | `LR Tuned ROC-AUC = 0.7321, Recall = 0.6237` | None | None |
| 3.8 | Hyperparameter tuning (`ParamGridBuilder`, `CrossValidator`) | `banking_ml.ipynb` (Cells 10–12) | Implemented | **COMPLETE** | `machine_learning/outputs/model_comparison.csv` | None | None |
| 3.9 | Feature importances / coefficients analysis | `banking_ml.ipynb` & `model_interpretation.md` | Implemented | **COMPLETE** | `machine_learning/outputs/feature_importance.csv` | None | None |
| 3.10 | Native Spark binary `PipelineModel` persistence | `machine_learning/models/final_banking_model/` | Implemented | **BLOCKED** | `model_metadata.json` (`WINDOWS_NATIVEIO_BLOCKED`) | `winutils.exe` missing on Windows | Save/load in Linux/Docker or install `winutils.exe` |

---

## Part 4: Streaming (`Real-Time Transaction Analysis.docx`)

| # | Requirement | Existing File / Section | Implementation Status | Execution Status | Evidence / Output Location | Missing Work | Recommended Action |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| 4.1 | `bank.csv` chunk-stream simulation (`age`, `job`, `balance`, `duration`, `y`) & avg balance/duration by `job` | `streaming/scripts/bank_chunk_stream_simulator.py` | Implemented | **PARTIAL** | `streaming/outputs/bank_chunk_job_agg.csv` (tested in batch-simulation mode on 3 chunks / 300 rows) | Live `readStream` blocked on Windows without `winutils.exe` | Run in Linux/Docker for live file-stream mode |
| 4.2 | Trained ML model integrated for per-record predictions on streamed chunks | `streaming/scripts/bank_chunk_stream_simulator.py` | Implemented | **PARTIAL** | `streaming/outputs/bank_chunk_predictions.csv` | Reconstructed LR model used in batch-simulation mode | Run in Linux/Docker with live stream |
| 4.3 | Window operations (10s / 1m / 5m) & trend analysis | `streaming_processor.py`, `test_streaming.py`, `bank_chunk_stream_simulator.py` | Implemented | **PARTIAL** | `streaming/outputs/bank_chunk_1min_windows.csv`, `test_window_aggregations.csv` | Live `writeStream` checkpointing blocked on Windows | Run in Linux/Docker for live checkpointed windows |
| 4.4 | Watermarking for late/out-of-order data | `streaming_processor.py` (`2 min`), `bank_chunk_stream_simulator.py` (`30 sec`) | Implemented | **PARTIAL** | `documentation/streaming_results.md` | Live `readStream` / `checkpointLocation` blocked on Windows | Run in Linux/Docker |
| 4.5 | Separate synthetic transaction stream & demo alerts | `generate_transactions.py`, `banking_streaming_demo.ipynb` | Implemented | **COMPLETE** | `data/streaming/incoming/` (`60` events), `demo_synthetic_alerts.csv` (`8` alerts) | None (kept separate from `bank.csv`) | None |

---

## Part 5: Data Parallelism (`Efficient Data Handling through Data Parallelism.docx`)

| # | Requirement | Existing File / Section | Implementation Status | Execution Status | Evidence / Output Location | Missing Work | Recommended Action |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| 5.1 | Load `bank.csv`, inspect rows, divide into partitions | `parallelism/scripts/partition_analysis.py`, `data_parallelism_experiment.ipynb` | Implemented | **COMPLETE** | `parallelism/outputs/partition_distribution.csv` | None | None |
| 5.2 | Parallel average balance by `job` category | `parallelism/scripts/partition_analysis.py` | Implemented | **COMPLETE** | `parallelism/outputs/physical_plan.txt` | None | None |
| 5.3 | Top 5 age groups with highest loan counts | `parallelism/scripts/official_parallelism_tasks.py` | Implemented | **PARTIAL** | `parallelism/outputs/official_parallelism_results.txt` (`30-39: 1237`) | `bank.csv` has binary `housing`/`loan` flags, not numeric loan amounts | Documented schema note |
| 5.4 | Classification model training on partitioned train/test sets | `parallelism/scripts/official_parallelism_tasks.py` | Implemented | **COMPLETE** | `official_parallelism_results.txt` (`ROC-AUC = 0.7130` on 4 train / 2 test partitions) | None | None |
| 5.5 | Resource monitoring (CPU & memory via `psutil`) | `parallelism/scripts/official_parallelism_tasks.py` | Implemented | **COMPLETE** | `parallelism/outputs/resource_monitoring.csv` | None | None |
| 5.6 | Multiple parallel task management & scheduling | `parallelism/scripts/official_parallelism_tasks.py` (`ThreadPoolExecutor`) & `performance_comparison.py` | Implemented | **COMPLETE** | `official_parallelism_results.txt` (`job_groups=12, edu_groups=8`), `performance_comparison.csv` | None | None |
