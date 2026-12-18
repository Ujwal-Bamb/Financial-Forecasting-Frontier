# Reflective Summary — Financial Forecasting Frontier: Distributed ML

**Program:** Almabetter — Masters in Data Science (ML Track Module 2 Capstone)
**Repository:** `https://github.com/Ujwal-Bamb/Financial-Forecasting-Frontier`
**Primary Dataset:** `data/raw/bank.csv` (`4,521` rows × `17` columns)

## 1. Project Overview

This capstone implements a five-part distributed data engineering and machine learning workflow on the UCI Bank Marketing dataset (`bank.csv`):
1. **Part 1 — Hadoop and Hive:** HDFS ingestion, Python MapReduce, and HiveQL analytics.
2. **Part 2 — Spark EDA:** Distributed exploratory analysis and visualizations.
3. **Part 3 — Spark ML:** Leakage-safe predictive modeling and Docker model persistence.
4. **Part 4 — Data Parallelism:** Partitioning benchmarks and resource monitoring.
5. **Part 5 — Real-Time Streaming:** Chunked `bank.csv` Structured Streaming, watermarking, and live ML scoring.

## 2. Business Problem

Retail banks incur high agent outreach costs when promoting term deposits, while baseline conversion is only `11.52%` (`521` of `4,521` customers). Predicting **pre-contact** subscription propensity enables targeted outreach and higher campaign efficiency.

## 3. Dataset Description

- **Dimensions:** `4,521` records × `17` columns (`7` numerical, `9` categorical, `1` binary target `y`).
- **Class Balance:** `no` = `4,000` (`88.48%`), `yes` = `521` (`11.52%`).
- **Schema Constraints:** `bank.csv` contains static bank marketing records—no `year` column, no original transaction timestamps, and no numeric loan dollar amounts (`housing` and `loan` are binary flags; `balance` is account balance).

## 4. System Architecture

See [System Architecture](architecture.md) for the Mermaid architecture diagram and data flow across the five modules.

## 5. Hadoop and Hive Implementation

- **HDFS and Hive:** `/banking_project/raw/bank.csv` (`375,542` bytes) and `banking_data.client_info` (`4,521` rows) were verified in Docker (`bank-namenode`, `bank-datanode`, `bank-hiveserver2`).
- **Hadoop Streaming MapReduce (`H1`–`H5`):** `H1` and `H2` completed on `bank-namenode` (`cluster_mr1_output.txt`, `cluster_mr2_output.txt`), and all five scripts (`mr1`–`mr5`) were verified locally (`hadoop/outputs/`). `H3`–`H5` cluster runs await manual Docker re-execution.
- **HiveQL (`Q1`–`Q13`):** `Q1`–`Q9` completed via Beeline (`hive_batch_a_results.txt`); `Q10`–`Q11` are permanently `BLOCKED` (no `year` column); `Q12`–`Q13` await manual Docker re-execution.

## 6. Spark EDA Findings

Executed in `spark/notebooks/Exploratory_Data_Analysis_with_Apache_Spark.ipynb` (`46` cells) and `spark/scripts/spark_eda_tasks.py` (`documentation/eda_findings.md`, 6 charts in `spark/outputs/`):
- `poutcome = success` converts at `64.34%` vs. `9.10%` for `unknown`.
- `retired` (`23.48%`) and `student` (`22.62%`) convert highest; `blue-collar` (`7.29%`) lowest.
- `1,481 / 4,521` clients have `balance > 1,000`; `corr(age, balance) = 0.0838`.

## 7. Spark ML Methodology and Results

Executed in `machine_learning/notebooks/Predictive_Modeling_for_Banking_Trends.ipynb` (`45` cells, `15` code cells, `0` errors):
- **Leakage Prevention:** `duration` excluded from the primary pre-contact model (secondary leakage demo proved `duration` inflates ROC-AUC above `0.89`).
- **Pipeline:** Stratified 80/20 split (`seed=42`), training-only balanced class weights, `Imputer` → `StringIndexer` → `OneHotEncoder` → `VectorAssembler` → `StandardScaler`.
- **Tuned Test Metrics (`model_comparison.csv`, Spark `4.3.0`):**
  - **Logistic Regression (Tuned):** Accuracy `0.7136`, Precision `0.2135`, Recall `0.6129`, F1 `0.3167`, ROC-AUC `0.7548`, PR-AUC `0.3333`.
  - **Decision Tree (Tuned):** Accuracy `0.5553`, Precision `0.1535`, Recall `0.6882`, F1 `0.2510`, ROC-AUC `0.5731`, PR-AUC `0.3018`.
  - **Random Forest (Tuned):** Accuracy `0.7765`, Precision `0.2609`, Recall `0.5806`, F1 `0.3600`, ROC-AUC `0.7573`, PR-AUC `0.3718`.
- **Docker Model Persistence:** `machine_learning/scripts/train_and_persist_banking_model.py` trained, saved, and independently reloaded the `22`-stage `spark_pipeline_model` in `banking-spark:4.3.0-python3.11` (`regParam = 0.1`, `elasticNetParam = 0.0`, `3,662` train / `859` test, mean CV ROC-AUC `0.721122`). `predict_customer.py` loads the saved artifact directly without retraining.

## 8. Data Parallelism Implementation and Results

Executed in `parallelism/scripts/partition_analysis.py`, `performance_comparison.py`, `parallelism_tasks.py`, and `Efficient_Data_Handling_through_Data_Parallelism.ipynb` (`9` cells, `local[*]`):
- `initial=1 (4,521)`, `repartition(4)`, `repartition(8)`, `coalesce(2)`.
- `repartition_1` median `0.9698s` vs. `repartition_8` `4.7435s` (over-partitioning overhead on a 367 KB dataset); `coalesce_8_to_2_cached` `0.4422s`.
- Partitioned Logistic Regression `ROC-AUC = 0.7130`; `psutil` CPU/memory logged in `parallelism/outputs/resource_monitoring.csv`.

## 9. Streaming Architecture and Limitations

Standardized on sequential CSV chunks of `bank.csv` (`300` rows with simulated `event_timestamp`) in `streaming/scripts/bank_chunk_stream_simulator.py`, `streaming_processor.py`, `test_streaming.py`, and `Real_Time_Transaction_Analysis.ipynb` (`12` cells, `0` errors). In Linux Docker (`banking-spark:4.3.0-python3.11`), `streaming_processor.py` ran four independent checkpointed queries (`bank_1m` recovery, `bank_job_agg`, `bank_10s`, and `bank_predictions` reusing the `22`-stage `spark_pipeline_model`) plus a controlled late-event watermark demo (`numRowsDroppedByWatermark = 1`). Live `readStream` checkpointing remains blocked on native Windows without `winutils.exe`.

## 10. Windows Environment Limitations

1. Missing `winutils.exe` / `hadoop.dll` (`HADOOP_HOME` unset) blocks native Windows `PipelineModel.write()`/`load()` and live Structured Streaming file-source/checkpointing.
2. Project folder path spaces (`Financial Forecasting Frontier`) and hostname underscores require `subst X:` mapping and `127.0.0.1` loopback binding.

## 11. Challenges and Solutions

- **Spark Python Worker Timeout:** Resolved by mapping `X:\` via `subst` and explicitly binding `PYSPARK_PYTHON`, `PYSPARK_DRIVER_PYTHON`, `SPARK_HOME`, `SPARK_LOCAL_IP=127.0.0.1`, and `SPARK_LOCAL_HOSTNAME=127.0.0.1` in `spark/scripts/spark_utils.py`.
- **Native Parquet / Model Persistence Failures on Windows:** Resolved via PyArrow Parquet fallback in `data_preprocessing.py` and Linux Docker (`banking-spark:4.3.0-python3.11`) for `22`-stage `PipelineModel` persistence and Structured Streaming.

## 12. Technical Learning Outcomes

`[MANUAL INPUT NEEDED: PERSONAL REFLECTION]`

## 13. Business Implications

- Prioritize prior campaign responders (`poutcome = success`, `64.34%` conversion) and customers without housing/personal loans.
- Rank customers by predicted probability `P(yes)` rather than uniform calling.

## 14. Future Improvements

- Tune probability decision thresholds on a dedicated validation split to align outreach volume with agent capacity.
- Complete remaining Docker MapReduce (`H3`–`H5`) and Hive (`Q12`–`Q13`) executions.

## 15. Canonical Notebooks and Scripts

- **Part 1 (Hadoop & Hive):** `hadoop/mapreduce/mr1..mr5.py`, `hive/sql/hive_queries.sql`
- **Part 2 (Spark EDA):** `spark/notebooks/Exploratory_Data_Analysis_with_Apache_Spark.ipynb`, `spark/scripts/spark_eda_tasks.py`
- **Part 3 (Spark ML):** `machine_learning/notebooks/Predictive_Modeling_for_Banking_Trends.ipynb`, `machine_learning/scripts/train_and_persist_banking_model.py`, `machine_learning/predict_customer.py`
- **Part 4 (Data Parallelism):** `parallelism/notebooks/Efficient_Data_Handling_through_Data_Parallelism.ipynb`, `parallelism/scripts/partition_analysis.py`, `parallelism/scripts/performance_comparison.py`, `parallelism/scripts/parallelism_tasks.py`
- **Part 5 (Streaming):** `streaming/notebooks/Real_Time_Transaction_Analysis.ipynb`, `streaming/scripts/streaming_processor.py`, `streaming/scripts/bank_chunk_stream_simulator.py`, `streaming/scripts/test_streaming.py`

## 16. Manual Evidence and Links

- **Execution Screenshots:** `[MANUAL INPUT NEEDED: EXECUTION SCREENSHOT]`
- **Presentation Video (15+ min):** `[MANUAL INPUT NEEDED: VIDEO LINK]`
- **Google Drive Submission Folder:** `[MANUAL INPUT NEEDED: GOOGLE DRIVE LINK]`
- **Google Colab Link:** `[MANUAL INPUT NEEDED: COLAB LINK]`
