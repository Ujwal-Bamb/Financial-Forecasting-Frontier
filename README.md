# Financial Forecasting Frontier: Distributed ML

**Almabetter Masters in Data Science — Module 2 Capstone Project**

---

## 1. Project Overview

**Financial Forecasting Frontier: Distributed ML** is an end-to-end banking analytics and term-deposit subscription prediction system built with **Apache Spark 4.3.0 (PySpark)** and **Spark MLlib**, alongside an independent **Spark Structured Streaming** demonstration on synthetic transaction events and **Spark Data Parallelism** benchmarks.

## 2. Business Problem

Retail banks run direct marketing campaigns to promote term-deposit subscriptions, where baseline conversion is low (`11.52%` in `bank.csv`). Predicting **pre-contact** subscription propensity allows campaign teams to prioritize likely subscribers and reduce outreach waste.

## 3. Dataset Description (`data/raw/bank.csv`)

- **Rows:** `4,521` | **Columns:** `17` | **Nulls:** `0` | **Duplicates:** `0`
- **Target (`y`):** `no` (`4,000` / `88.48%`), `yes` (`521` / `11.52%`)
- **Leakage Rule:** `duration` (last call length in seconds) is excluded from the primary prediction model because it is unknown before contacting a customer.

## 4. Technologies

- **Python `3.13.8`** (`.venv` + `banking_venv` Jupyter kernel), **OpenJDK `21.0.13.1` LTS**
- **Apache Spark / PySpark `4.3.0`** (Spark SQL, Spark MLlib, Structured Streaming)
- **Supporting Libraries:** `pandas`, `numpy`, `matplotlib`, `seaborn`, `scikit-learn`, `pyarrow`, `scipy`, `jupyter`, `notebook`
- **Configured (Not Active):** Apache Hadoop `3.3.6` & Apache Hive `4.0.0` via Docker Compose (`hadoop/configuration/docker-compose.yml`)

## 5. Folder Structure

```text
Financial Forecasting Frontier/
├── data/
│   ├── raw/                  # Immutable bank.csv copy
│   ├── processed/            # Leakage-safe Parquet (bank_cleaned/, bank_cleaned_with_duration/)
│   └── streaming/            # Synthetic JSON batches (incoming/) & checkpoints/
├── hadoop/                   # Docker Compose HDFS config & PowerShell scripts (unverified)
├── hive/                     # HiveQL DDL & analytical queries (unverified)
├── spark/
│   ├── notebooks/            # banking_spark_eda.ipynb
│   ├── scripts/              # spark_utils.py, inspect_bank_data.py, data_preprocessing.py, smoke_test_spark.py, test_python_worker.py
│   └── outputs/              # 5 EDA PNG charts
├── machine_learning/
│   ├── notebooks/            # banking_ml.ipynb, banking_ml_submission.ipynb
│   ├── models/               # final_banking_model/ (JSON metadata, metrics, feature_info)
│   ├── outputs/              # model_comparison.csv, feature_importance.csv, 4 evaluation PNGs
│   └── predict_customer.py   # Reconstructed Spark MLlib pipeline scoring script
├── streaming/
│   ├── notebooks/            # banking_streaming_demo.ipynb
│   ├── scripts/              # generate_transactions.py, streaming_processor.py, test_streaming.py
│   └── outputs/              # Aggregations CSV, alerts CSV, streaming_city_totals.png
├── parallelism/
│   ├── notebooks/            # data_parallelism_experiment.ipynb
│   ├── scripts/              # partition_analysis.py, performance_comparison.py
│   └── outputs/              # partition_distribution.csv, performance_comparison.csv, physical_plan.txt, benchmark PNG
├── documentation/            # Audits, validation, EDA, evaluation, architecture, final report, checklist
├── presentation/             # presentation_outline.md, presentation_script.md
├── logs/
├── .venv/
├── requirements.txt
└── README.md
```

## 6. Environment Setup & Windows `X:` Drive Mapping

Because the project folder path contains spaces (`Financial Forecasting Frontier`) and the Windows hostname contains underscores, Spark commands should be executed from a mapped `X:` drive:

```powershell
# Map X: once per Windows session (if not already mapped)
subst X: "C:\Almabetter\Projects\Financial Forecasting Frontier"
Set-Location X:\

# Set Spark environment variables
$env:PYSPARK_PYTHON = "X:\.venv\Scripts\python.exe"
$env:PYSPARK_DRIVER_PYTHON = "X:\.venv\Scripts\python.exe"
$env:SPARK_HOME = "X:\.venv\Lib\site-packages\pyspark"
$env:SPARK_LOCAL_IP = "127.0.0.1"
$env:SPARK_LOCAL_HOSTNAME = "localhost"
```

## 7. Verified Commands (Tested)

```powershell
# 1. Spark smoke test
X:\.venv\Scripts\python.exe X:\spark\scripts\smoke_test_spark.py

# 2. Dataset validation & leakage-safe preprocessing
X:\.venv\Scripts\python.exe X:\spark\scripts\inspect_bank_data.py
X:\.venv\Scripts\python.exe X:\spark\scripts\data_preprocessing.py

# 3. Execute notebooks (EDA, ML, Submission, Parallelism, Streaming Demo)
X:\.venv\Scripts\python.exe -m nbconvert --to notebook --execute --inplace X:\spark\notebooks\banking_spark_eda.ipynb --ExecutePreprocessor.kernel_name=banking_venv
X:\.venv\Scripts\python.exe -m nbconvert --to notebook --execute --inplace X:\machine_learning\notebooks\banking_ml.ipynb --ExecutePreprocessor.kernel_name=banking_venv --ExecutePreprocessor.timeout=600
X:\.venv\Scripts\python.exe -m nbconvert --to notebook --execute --inplace X:\machine_learning\notebooks\banking_ml_submission.ipynb --ExecutePreprocessor.kernel_name=banking_venv
X:\.venv\Scripts\python.exe -m nbconvert --to notebook --execute --inplace X:\parallelism\notebooks\data_parallelism_experiment.ipynb --ExecutePreprocessor.kernel_name=banking_venv
X:\.venv\Scripts\python.exe -m nbconvert --to notebook --execute --inplace X:\streaming\notebooks\banking_streaming_demo.ipynb --ExecutePreprocessor.kernel_name=banking_venv

# 4. Customer prediction (reconstructed Spark MLlib pipeline)
X:\.venv\Scripts\python.exe X:\machine_learning\predict_customer.py

# 5. Synthetic streaming generator & tests
X:\.venv\Scripts\python.exe X:\streaming\scripts\generate_transactions.py --num-events 60 --batch-size 15 --seed 42 --overwrite
X:\.venv\Scripts\python.exe X:\streaming\scripts\test_streaming.py

# 6. Data parallelism scripts
X:\.venv\Scripts\python.exe X:\parallelism\scripts\partition_analysis.py
X:\.venv\Scripts\python.exe X:\parallelism\scripts\performance_comparison.py
```

### Commands Requiring Additional Setup (Unverified on Host)
- **Hadoop HDFS & Hive (Docker):** `hadoop/scripts/start_hadoop.ps1`, `upload_bank_data.ps1`, `hive/scripts/run_hive_queries.ps1` (requires pulling `apache/hive:4.0.0`).
- **Live Structured Streaming File Source:** `streaming/scripts/streaming_processor.py` (blocked on Windows without `winutils.exe` / `hadoop.dll`; runs on Linux/Docker).

## 8. Model Evaluation Summary (`banking_ml.ipynb`, Test Set `n = 864`)

| Model | Accuracy | Precision | Recall | F1 | ROC-AUC |
| :--- | ---: | ---: | ---: | ---: | ---: |
| Logistic Regression (Baseline) | 0.7037 | 0.2079 | 0.6237 | 0.3118 | 0.7393 |
| Decision Tree (Baseline) | 0.5764 | 0.1596 | 0.6882 | 0.2591 | 0.6062 |
| Random Forest (Baseline) | 0.7708 | 0.2464 | 0.5484 | 0.3400 | 0.7284 |
| **Logistic Regression (Tuned)** | **0.7002** | **0.2057** | **0.6237** | **0.3093** | **0.7321** |
| Decision Tree (Tuned) | 0.6065 | 0.1707 | 0.6882 | 0.2735 | 0.6293 |
| Random Forest (Tuned) | 0.7650 | 0.2356 | 0.5269 | 0.3256 | 0.7196 |

## 9. Known Limitations

1. **Windows `winutils.exe` / `NativeIO`:** Blocks native Spark `PipelineModel.write()`/`load()` and live Structured Streaming file-source/checkpointing.
2. **HDFS & Hive:** Docker configs and SQL scripts exist, but containers were not started and Hive queries were not executed.
3. **Local Execution:** All Spark jobs ran on `local[*]` / `local[2]` on a single Windows machine, not a multi-node cluster.
