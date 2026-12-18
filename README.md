# Financial Forecasting Frontier: Distributed ML

**Program:** Almabetter — Masters in Data Science (ML Track Module 2 Capstone)
**GitHub Repository:** `https://github.com/Ujwal-Bamb/Financial-Forecasting-Frontier`

## 1. Project Overview and Business Problem

Retail banks run direct marketing campaigns to promote term-deposit subscriptions (`y = yes/no`). With a baseline conversion rate of `11.52%` (`521` of `4,521` customers), uniform outreach wastes agent capacity. This capstone implements five distributed data engineering and machine learning modules on `data/raw/bank.csv` using **Apache Hadoop**, **Apache Hive**, **Apache Spark**, **Spark MLlib**, **Data Parallelism**, and **Spark Structured Streaming**.

## 2. Dataset Overview (`data/raw/bank.csv`)

- **Dimensions:** `4,521` rows × `17` columns (`0` nulls, `0` exact duplicates)
- **Target (`y`):** `no` = `4,000` (`88.48%`), `yes` = `521` (`11.52%`)
- **Schema Constraints:** Contains `day` and `month` only (no `year` column or original transaction timestamps); `balance` represents account balance, and `housing`/`loan` are binary (`yes`/`no`) flags rather than numeric loan amounts.
- **Leakage Rule:** `duration` (last call length) is excluded from the primary pre-contact prediction model.

## 3. Five Project Parts (Official Order)

1. **Part 1 — Hadoop and Hive:** HDFS ingestion (`/banking_project/raw/bank.csv`), five Python MapReduce jobs (`H1`–`H5`), and HiveQL analytics on `banking_data.client_info` (`Q1`–`Q13`).
2. **Part 2 — Spark EDA:** Distributed exploratory analysis (`banking_spark_eda.ipynb`, `46` cells) and supplementary PySpark tasks (`official_spark_eda_tasks.py`) producing six charts in `spark/outputs/`.
3. **Part 3 — Spark ML:** Leakage-safe preprocessing, Mann-Whitney U testing, 3-fold `CrossValidator` tuning across Logistic Regression, Decision Tree, and Random Forest (`banking_ml.ipynb`, `45` cells), and `22`-stage `PipelineModel` persistence in Docker (`predict_customer.py`).
4. **Part 4 — Data Parallelism:** Partition distribution, physical plan inspection, `repartition` vs. `coalesce` benchmarks, partitioned Logistic Regression, and `psutil` CPU/memory monitoring (`data_parallelism_experiment.ipynb`, `9` cells).
5. **Part 5 — Real-Time Streaming:** Chunked `bank.csv` streaming (`bank_chunk_stream_simulator.py`, `streaming_processor.py`, `banking_streaming_demo.ipynb`, `12` cells) with `10s`/`1m` windows, `30s` watermarking, late-event dropping, and live `22`-stage ML scoring in Linux Docker.

## 4. Technology Stack

- **Windows Host Environment:** Python `3.13.8` (`.venv` + `banking_venv_x` Jupyter kernel), OpenJDK `21.0.13.1` LTS, Apache Spark / PySpark `4.3.0`
- **Python Libraries:** `pandas`, `numpy`, `matplotlib`, `seaborn`, `scikit-learn`, `pyarrow`, `psutil`, `jupyter`, `notebook`
- **Linux Docker Environments:**
  - `banking-spark:4.3.0-python3.11` (Spark `4.3.0`, Python `3.11.18`, Java `21.0.13`) for native `PipelineModel` persistence and live Structured Streaming
  - `bank-namenode`, `bank-datanode` (`apache/hadoop:3.3.6`), and `bank-hiveserver2` (`apache/hive:4.0.0`) for HDFS, Hadoop Streaming, and Hive/Tez

## 5. System Architecture

```mermaid
flowchart TB
    Data["data/raw/bank.csv<br/>(4,521 rows x 17 cols)"] --> P1["Part 1: Hadoop & Hive<br/>HDFS + mr1..mr5.py + HiveQL"]
    Data --> P2["Part 2: Spark EDA<br/>banking_spark_eda.ipynb + official_spark_eda_tasks.py"]
    Data --> P3["Part 3: Spark ML<br/>banking_ml.ipynb -> 22-stage spark_pipeline_model"]
    Data --> P4["Part 4: Data Parallelism<br/>data_parallelism_experiment.ipynb + psutil monitoring"]
    Data --> P5["Part 5: Real-Time Streaming<br/>streaming_processor.py + banking_streaming_demo.ipynb"]
```

## 6. Repository Structure

```text
Financial Forecasting Frontier/
├── README.md
├── requirements.txt
├── .gitignore
├── bank.csv
├── data/
│   ├── raw/bank.csv
│   ├── processed/            # Leakage-safe Parquet (bank_cleaned/, bank_cleaned_with_duration/)
│   └── streaming/            # bank_chunks/ (CSV chunks) & checkpoints/
├── hadoop/
│   ├── configuration/        # docker-compose.yml, core-site.xml, hdfs-site.xml
│   ├── mapreduce/            # mr1..mr5 Python MapReduce jobs
│   ├── outputs/              # Local & cluster MapReduce outputs
│   └── scripts/              # start_hadoop.ps1, stop_hadoop.ps1, upload_bank_data.ps1
├── hive/
│   ├── scripts/              # run_hive_queries.ps1
│   ├── outputs/              # Verified Beeline query outputs
│   └── sql/                  # create_database.sql, create_table.sql, official_hive_queries.sql
├── spark/
│   ├── notebooks/            # banking_spark_eda.ipynb
│   ├── scripts/              # spark_utils.py, inspect_bank_data.py, data_preprocessing.py, official_spark_eda_tasks.py
│   └── outputs/              # 6 EDA PNGs & official_eda_results.txt
├── machine_learning/
│   ├── notebooks/            # banking_ml.ipynb
│   ├── models/               # final_banking_model/ (spark_pipeline_model + metadata JSONs)
│   ├── outputs/              # model_comparison.csv, feature_importance.csv, 4 evaluation PNGs
│   ├── scripts/              # train_and_persist_banking_model.py
│   └── predict_customer.py
├── parallelism/
│   ├── notebooks/            # data_parallelism_experiment.ipynb
│   ├── scripts/              # partition_analysis.py, performance_comparison.py, official_parallelism_tasks.py
│   └── outputs/              # partition_distribution.csv, performance_comparison.csv, resource_monitoring.csv
├── streaming/
│   ├── notebooks/            # banking_streaming_demo.ipynb
│   ├── scripts/              # bank_chunk_stream_simulator.py, streaming_processor.py, test_streaming.py
│   └── outputs/              # Chunk aggregations, 10s/1m windows, predictions, anomalies CSVs
├── documentation/            # Capstone reports, architecture, audit, and execution guides
└── presentation/             # presentation_outline.md, presentation_script.md
```

## 7. Environment Setup and Execution

```powershell
# 1. Create and activate virtual environment
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt

# 2. Map X: drive to avoid path-with-spaces issues in Spark
subst X: "C:\Almabetter\Projects\Financial Forecasting Frontier"
Set-Location X:\
$env:PYSPARK_PYTHON = "X:\.venv\Scripts\python.exe"
$env:PYSPARK_DRIVER_PYTHON = "X:\.venv\Scripts\python.exe"
$env:SPARK_HOME = "X:\.venv\Lib\site-packages\pyspark"
$env:SPARK_LOCAL_IP = "127.0.0.1"
$env:SPARK_LOCAL_HOSTNAME = "localhost"
```

See [Execution Guide](documentation/execution_guide.md) for module-by-module Windows and Docker commands.

## 8. Verified Highlights

- **Part 1 (Hadoop & Hive):** `H1`–`H2` (`cluster_mr1_output.txt`, `cluster_mr2_output.txt`) and Hive `Q1`–`Q9` (`hive_batch_a_results.txt`) verified in Docker; `Q10`–`Q11` blocked by missing `year` column.
- **Part 2 — Spark EDA:** `1,481 / 4,521` clients have `balance > 1,000`; `poutcome = success` converts at `64.34%`; `retired` (`23.48%`) and `student` (`22.62%`) convert highest; `corr(age, balance) = 0.0838`; `7` EDA charts in `spark/outputs/`.
- **Part 3 (Spark ML):** `22`-stage `spark_pipeline_model` persisted and independently reloaded in Docker (`regParam = 0.1`, `elasticNetParam = 0.0`, mean CV ROC-AUC `0.721122`); `predict_customer.py` loads the saved artifact directly without retraining.
- **Part 4 — Data Parallelism:** `repartition_1` median `0.9698s` vs. `repartition_8` `4.7435s`; `coalesce_8_to_2_cached` `0.4422s`; partitioned LR `ROC-AUC = 0.7130`; `psutil` telemetry (`86.2%–100.0%` CPU, `101.61 MB` startup RSS → `15.67 MB` after training, `90.6%–92.4%` system memory).
- **Part 5 — Real-Time Streaming:** `streaming_processor.py` verified in Docker across four independent checkpoints (`bank_1m`: 4/4/True, `bank_job_agg`: 4/4/True, `bank_10s`: 4/4/True, `bank_predictions`: 3/3/False) plus controlled late-event watermark dropping (`numRowsDroppedByWatermark = 1`).

## 9. Important Limitations

1. **Windows Native I/O (`winutils.exe` / `hadoop.dll`):** Native `PipelineModel.write()`/`load()` and live `readStream` checkpointing are blocked on Windows; both are verified in Linux Docker (`banking-spark:4.3.0-python3.11`).
2. **Dataset Schema Constraints:** `bank.csv` lacks `year`, original transaction timestamps, and numeric loan amounts; streaming timestamps are simulated.
3. **Local Spark Execution:** All Spark workloads ran on single-node `local[*]` / `local[2]`, not a multi-node cluster.
4. **Remaining Part 1 Docker Tasks:** `H3`–`H5` cluster outputs and Hive `Q12`–`Q13` await manual Docker re-execution (`logs/` and `hadoop/outputs/` retain local runs).

## 10. Canonical Notebooks, Final Submission, and Documentation

### Canonical Notebooks
- [Part 2 — Spark EDA (`banking_spark_eda.ipynb`, 46 cells)](spark/notebooks/banking_spark_eda.ipynb)
- [Part 3 — Spark ML (`banking_ml.ipynb`, 45 cells)](machine_learning/notebooks/banking_ml.ipynb)
- [Part 4 — Data Parallelism (`data_parallelism_experiment.ipynb`, 12 cells)](parallelism/notebooks/data_parallelism_experiment.ipynb)
- [Part 5 — Real-Time Streaming (`banking_streaming_demo.ipynb`, 17 cells)](streaming/notebooks/banking_streaming_demo.ipynb)

### Final Submission DOCX Reports (`Final_Submission/`)
- [Data Analysis and Management using Hadoop & Hive.docx](Final_Submission/Data%20Analysis%20and%20Management%20using%20Hadoop%20%26%20Hive.docx)
- [Exploratory Data Analysis (EDA) with Spark.docx](Final_Submission/Exploratory%20Data%20Analysis%20%28EDA%29%20with%20Spark.docx)
- [Predictive Modeling for Banking Trends.docx](Final_Submission/Predictive%20Modeling%20for%20Banking%20Trends.docx)
- [Efficient Data Handling through Data Parallelism.docx](Final_Submission/Efficient%20Data%20Handling%20through%20Data%20Parallelism.docx)
- [Real-Time Transaction Analysis.docx](Final_Submission/Real-Time%20Transaction%20Analysis.docx)

### Documentation Navigation

- [System Architecture](documentation/architecture.md)
- [Dataset Validation](documentation/dataset_validation.md)
- [Execution Guide](documentation/execution_guide.md)
- [Spark EDA Findings](documentation/eda_findings.md)
- [Model Evaluation](documentation/model_evaluation.md)
- [Model Interpretation](documentation/model_interpretation.md)
- [Streaming Results](documentation/streaming_results.md)
- [Known Limitations](documentation/limitations.md)
- [Official Requirement Gap Audit](documentation/official_requirement_gap_audit.md)
- [Reflective Summary](documentation/reflective_summary.md)
