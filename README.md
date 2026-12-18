# Financial Forecasting Frontier: Distributed ML

**Program:** Almabetter, Masters in Data Science (ML Track Module 2 Capstone)  
**GitHub Repository:** `https://github.com/Ujwal-Bamb/Financial-Forecasting-Frontier`

## 1. Project Overview and Business Problem

Retail banks run direct marketing campaigns to promote term-deposit subscriptions (`y = yes/no`). With a baseline conversion rate of `11.52%` (`521` of `4,521` customers), uniform outreach wastes agent capacity. This capstone implements five distributed data engineering and machine learning modules on `data/raw/bank.csv` using Apache Hadoop, Apache Hive, Apache Spark, Spark MLlib, Data Parallelism, and Spark Structured Streaming.

## 2. Dataset Overview (`data/raw/bank.csv`)

- **Dimensions:** `4,521` rows x `17` columns (`0` nulls, `0` exact duplicates)
- **Target (`y`):** `no` = `4,000` (`88.48%`), `yes` = `521` (`11.52%`)
- **Schema Constraints:** Contains `day` and `month` only (no `year` column or original transaction timestamps); `balance` represents account balance, and `housing`/`loan` are binary (`yes`/`no`) flags rather than numeric loan amounts.
- **Leakage Rule:** `duration` (last call length) is excluded from the primary pre-contact prediction model.

## 3. Five Project Parts (Official Order)

1. **Part 1: Hadoop and Hive:** HDFS ingestion (`/banking_project/raw/bank.csv`), five Python MapReduce jobs (`H1` to `H5`), and HiveQL analytics on `banking_data.client_info` (`Q1` to `Q13`).
2. **Part 2: Spark EDA:** Distributed exploratory analysis (`Exploratory_Data_Analysis_with_Apache_Spark.ipynb`, `73` cells) and PySpark tasks (`spark_eda_tasks.py`) producing seven charts in `spark/outputs/`.
3. **Part 3: Spark ML:** Leakage-safe preprocessing, Mann-Whitney U testing, 3-fold `CrossValidator` tuning across Logistic Regression, Decision Tree, and Random Forest (`Predictive_Modeling_for_Banking_Trends.ipynb`, `80` cells), and `22`-stage `PipelineModel` persistence in Docker (`predict_customer.py`).
4. **Part 4: Data Parallelism:** Partition distribution, physical plan inspection, `repartition` vs. `coalesce` benchmarks, partitioned Logistic Regression, and `psutil` CPU/memory monitoring (`Efficient_Data_Handling_through_Data_Parallelism.ipynb`, `25` cells).
5. **Part 5: Real-Time Streaming:** Chunked `data/raw/bank.csv` streaming (`bank_chunk_stream_simulator.py`, `streaming_processor.py`, `Real_Time_Transaction_Analysis.ipynb`, `28` cells) with `10s`/`1m` windows, `30s` watermarking, late-event dropping, and live `22`-stage ML scoring in Linux Docker.

## 4. Technology Stack

- **Windows Host Environment:** Python `3.13.8` (`.venv` + `banking_venv_x` Jupyter kernel), OpenJDK `21.0.13.1` LTS, Apache Spark / PySpark `4.3.0` (`local[*]` / `local[2]`)
- **Python Libraries:** `pandas`, `numpy`, `matplotlib`, `seaborn`, `scikit-learn`, `pyarrow`, `psutil`, `jupyter`, `notebook`
- **Linux Docker Environments:**
  - `banking-spark:4.3.0-python3.11` (Spark `4.3.0`, Python `3.11.18`, Java `21.0.13`) for native `PipelineModel` persistence and live Structured Streaming
  - `bank-namenode`, `bank-datanode` (`apache/hadoop:3.3.6`), and `bank-hiveserver2` (`apache/hive:4.0.0`) for HDFS, Hadoop Streaming, and Hive/Tez

## 5. System Architecture

```mermaid
flowchart LR
    Data["data/raw/bank.csv<br/>(4,521 x 17)"] --> P1["Part 1: Hadoop & Hive<br/>HDFS + mr1..mr5.py + hive_queries.sql"]
    Data --> P2["Part 2: Spark EDA<br/>Exploratory_Data_Analysis_with_Apache_Spark.ipynb + 7 PNGs"]
    P2 --> P3["Part 3: Spark ML<br/>Predictive_Modeling_for_Banking_Trends.ipynb -> 22-stage spark_pipeline_model"]
    P2 --> P4["Part 4: Data Parallelism<br/>Efficient_Data_Handling_through_Data_Parallelism.ipynb + psutil"]
    P3 --> P5["Part 5: Real-Time Streaming<br/>streaming_processor.py + persisted ML scoring"]
    P5 --> Out["Results & Final Reports<br/>reports/*.docx + documentation/"]
    P4 --> Out
    P1 --> Out
```

## 6. Repository Structure

```text
Financial Forecasting Frontier/
├── README.md
├── requirements.txt
├── .gitignore
├── reports/
│   ├── Data Analysis and Management using Hadoop & Hive.docx
│   ├── Exploratory Data Analysis (EDA) with Spark.docx
│   ├── Predictive Modeling for Banking Trends.docx
│   ├── Efficient Data Handling through Data Parallelism.docx
│   └── Real-Time Transaction Analysis.docx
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
│   └── sql/                  # create_database.sql, create_table.sql, hive_queries.sql
├── spark/
│   ├── notebooks/            # Exploratory_Data_Analysis_with_Apache_Spark.ipynb (73 cells)
│   ├── scripts/              # spark_utils.py, inspect_bank_data.py, data_preprocessing.py, spark_eda_tasks.py
│   └── outputs/              # 7 EDA PNGs & eda_results.txt
├── machine_learning/
│   ├── notebooks/            # Predictive_Modeling_for_Banking_Trends.ipynb (80 cells)
│   ├── models/               # final_banking_model/ (spark_pipeline_model + metadata JSONs)
│   ├── outputs/              # model_comparison.csv, feature_importance.csv, 4 evaluation PNGs
│   ├── scripts/              # train_and_persist_banking_model.py, verify_saved_banking_model.py
│   └── predict_customer.py
├── parallelism/
│   ├── notebooks/            # Efficient_Data_Handling_through_Data_Parallelism.ipynb (25 cells)
│   ├── scripts/              # partition_analysis.py, performance_comparison.py, parallelism_tasks.py
│   └── outputs/              # partition_distribution.csv, performance_comparison.csv, resource_monitoring.csv, parallelism_results.txt, physical_plan.txt, parallelism_benchmark.png
├── streaming/
│   ├── notebooks/            # Real_Time_Transaction_Analysis.ipynb (28 cells)
│   ├── scripts/              # bank_chunk_stream_simulator.py, streaming_processor.py, test_streaming.py
│   └── outputs/              # Chunk aggregations, 10s/1m windows, predictions, anomalies CSVs
└── documentation/            # architecture.md, dataset_validation.md, execution_guide.md, eda_findings.md, model_evaluation.md, model_interpretation.md, streaming_results.md, limitations.md, requirement_gap_audit.md, reflective_summary.md
```

## 7. Environment Setup and Execution

```powershell
# 1. Create and activate virtual environment
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt

# 2. Map X: drive to avoid path-with-spaces issues in Spark
subst X: "C:\path\to\Financial Forecasting Frontier"
Set-Location X:\
$env:PYSPARK_PYTHON = "X:\.venv\Scripts\python.exe"
$env:PYSPARK_DRIVER_PYTHON = "X:\.venv\Scripts\python.exe"
$env:SPARK_HOME = "X:\.venv\Lib\site-packages\pyspark"
$env:SPARK_LOCAL_IP = "127.0.0.1"
$env:SPARK_LOCAL_HOSTNAME = "localhost"
```

See [Execution Guide](documentation/execution_guide.md) for module-by-module Windows and Docker commands.

## 8. Verified Highlights

- **Part 1 (Hadoop & Hive Docker):** `H1` and `H2` (`cluster_mr1_output.txt`, `cluster_mr2_output.txt`) and Hive `Q1` to `Q9` (`hive_batch_a_results.txt`) verified in Docker; `Q10` and `Q11` are blocked by the missing `year` column; `H3` to `H5` cluster outputs and `Q12` to `Q13` await manual Docker re-execution (`hadoop/outputs/` retains local `mr1` to `mr5` runs).
- **Part 2 (Spark EDA, local Spark):** `1,481 / 4,521` clients have `balance > 1,000`; `poutcome = success` converts at `64.34%`; `retired` (`23.48%`) and `student` (`22.62%`) convert highest; `corr(age, balance) = 0.0838`; `7` EDA charts saved in `spark/outputs/`.
- **Part 3 (Spark ML, local Spark & Docker):**
  - Held-out test metrics (`859` rows, `duration` excluded): `Random Forest (Tuned)` ROC-AUC `0.7573`, Accuracy `0.7765`; `Logistic Regression (Tuned)` ROC-AUC `0.7548`, Recall `0.6129`.
  - Secondary `duration` leakage demonstration: ROC-AUC `0.8905` (excluded from primary scoring).
  - Docker persistence (`banking-spark:4.3.0-python3.11`): `22`-stage `spark_pipeline_model` saved and independently reloaded (`regParam = 0.1`, `elasticNetParam = 0.0`, mean CV ROC-AUC `0.721122`); `predict_customer.py` loads the saved artifact directly without retraining.
- **Part 4 (Data Parallelism, local Spark):** `repartition_1` median `0.9698s` vs. `repartition_8` `4.7435s`; `coalesce_8_to_2_cached` `0.4422s`; partitioned LR `ROC-AUC = 0.7130`; `psutil` telemetry (`75.0%–100.0%` CPU across recorded stages, process RSS ranging from `10.46 MB` to `101.61 MB`, and system memory usage of `90.6%–92.4%`).
- **Part 5 (Real-Time Streaming, Docker):** `streaming_processor.py` verified across four independent checkpoints (`bank_1m`: 4/4/True, `bank_job_agg`: 4/4/True, `bank_10s`: 4/4/True, `bank_predictions`: 3/3/False) plus controlled late-event watermark dropping (`numRowsDroppedByWatermark = 1`).

## 9. Important Limitations

1. **Windows Native I/O (`winutils.exe` / `hadoop.dll`):** Native `PipelineModel.write()`/`load()` and live `readStream` checkpointing are blocked on Windows; both are verified in Linux Docker (`banking-spark:4.3.0-python3.11`).
2. **Dataset Schema Constraints:** `data/raw/bank.csv` lacks `year`, original transaction timestamps, and numeric loan amounts; streaming timestamps are simulated.
3. **Local Spark Execution:** All Spark workloads ran on single-node `local[*]` / `local[2]`, not a multi-node cluster.
4. **Remaining Part 1 Docker Tasks:** `H3` to `H5` cluster outputs and Hive `Q12` to `Q13` await manual Docker re-execution.

## 10. Canonical Notebooks, Final Reports, and Documentation

### Canonical Notebooks (Repository & Google Drive)
- [Part 2: Spark EDA (`Exploratory_Data_Analysis_with_Apache_Spark.ipynb`, 73 cells)](spark/notebooks/Exploratory_Data_Analysis_with_Apache_Spark.ipynb) | [Open notebook](https://drive.google.com/file/d/1BRel86eI412plW44El71jPAejV30Iq0O/view?usp=drive_link)
- [Part 3: Spark ML (`Predictive_Modeling_for_Banking_Trends.ipynb`, 80 cells)](machine_learning/notebooks/Predictive_Modeling_for_Banking_Trends.ipynb) | [Open notebook](https://drive.google.com/file/d/1fHUMMLp73QcU9b_ADM-byKSU6rTYeIBf/view?usp=drive_link)
- [Part 4: Data Parallelism (`Efficient_Data_Handling_through_Data_Parallelism.ipynb`, 25 cells)](parallelism/notebooks/Efficient_Data_Handling_through_Data_Parallelism.ipynb) | [Open notebook](https://drive.google.com/file/d/1VlZ6RdFzLHMkq6YLjigqLAIVG6a6e_4Z/view?usp=drive_link)
- [Part 5: Real-Time Streaming (`Real_Time_Transaction_Analysis.ipynb`, 28 cells)](streaming/notebooks/Real_Time_Transaction_Analysis.ipynb) | [Open notebook](https://drive.google.com/file/d/1WKYppC0HmZHnJCwKEv48BG2xL7wFxPz_/view?usp=drive_link)

### Final Reports (`reports/`)
- [Data Analysis and Management using Hadoop & Hive.docx](reports/Data%20Analysis%20and%20Management%20using%20Hadoop%20%26%20Hive.docx)
- [Exploratory Data Analysis (EDA) with Spark.docx](reports/Exploratory%20Data%20Analysis%20%28EDA%29%20with%20Spark.docx)
- [Predictive Modeling for Banking Trends.docx](reports/Predictive%20Modeling%20for%20Banking%20Trends.docx)
- [Efficient Data Handling through Data Parallelism.docx](reports/Efficient%20Data%20Handling%20through%20Data%20Parallelism.docx)
- [Real-Time Transaction Analysis.docx](reports/Real-Time%20Transaction%20Analysis.docx)

### Documentation Navigation
- [System Architecture](documentation/architecture.md)
- [Dataset Validation](documentation/dataset_validation.md)
- [Execution Guide](documentation/execution_guide.md)
- [Spark EDA Findings](documentation/eda_findings.md)
- [Model Evaluation](documentation/model_evaluation.md)
- [Model Interpretation](documentation/model_interpretation.md)
- [Streaming Results](documentation/streaming_results.md)
- [Known Limitations](documentation/limitations.md)
- [Requirement Gap Audit](documentation/requirement_gap_audit.md)
- [Reflective Summary](documentation/reflective_summary.md)
