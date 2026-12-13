# Phase 2 Completion Report

**Project:** Financial Forecasting Frontier: Distributed ML  
**Date:** 2026-12-11  
**Workspace:** `C:\Almabetter\Projects\Financial Forecasting Frontier`

---

## 1. Phase 2 Component Status Summary

| Component | Status | Test Evidence & Observations | Remaining Work |
| :--- | :--- | :--- | :--- |
| **Spark EDA Notebook (`banking_spark_eda.ipynb`)** | COMPLETED | Executed end-to-end (`528,772` bytes); generated 5 charts in `spark/outputs/` and `documentation/eda_findings.md`. Used local `data/raw/bank.csv` (HDFS containers were not started in Phase 1). | None |
| **Data Preprocessing (`data_preprocessing.py`)** | COMPLETED | Executed with exit code `0`: `4,521` rows validated, `duration` excluded from primary dataset, Parquet saved via PyArrow fallback to `data/processed/bank_cleaned/` and `data/processed/bank_cleaned_with_duration/`. | None |
| **Spark MLlib Training & Tuning (`banking_ml.ipynb`)** | COMPLETED | Executed end-to-end (`394,003` bytes); trained & 3-fold `CrossValidator`-tuned Logistic Regression, Decision Tree, and Random Forest on weighted training data; saved `model_comparison.csv`, `feature_importance.csv`, and 4 charts in `machine_learning/outputs/`. | None |
| **Model Persistence (`final_banking_model/`)** | PARTIALLY COMPLETED | `evaluation_metrics.json`, `feature_info.json`, and `model_metadata.json` saved. **Native Spark `PipelineModel.write().save()` was BLOCKED** by missing Windows `winutils.exe` (`WINDOWS_NATIVEIO_BLOCKED: Py4JJavaError`), leaving `spark_pipeline_model/` empty. Independent `PipelineModel.load()` fails with `PATH_NOT_FOUND` on `spark_pipeline_model/metadata`. | Configure `winutils.exe` (`HADOOP_HOME`) on Windows or run save/load in Linux/Docker to persist binary Spark `PipelineModel`. |
| **Spark Python Worker Diagnostics** | COMPLETED | Verified `.venv\Scripts\python.exe` (`Python 3.13.8`, `PySpark 4.3.0`). Minimal `local[2]` RDD `map()` and DataFrame test (`spark/scripts/test_python_worker.py`) passed with exit code `0`. Documented in `documentation/spark_python_worker_diagnostics.md`. | None |
| **Prediction Workflow (`predict_customer.py`)** | COMPLETED (via Reconstruction) | Executed with exit code `0`; **reconstructs/refits** the saved `LogisticRegression` Spark MLlib pipeline from `model_metadata.json` (does not load an original saved binary model) and predicts `yes` (`P(yes)=0.7249`) on a held-out `yes` customer. | Switch to direct `PipelineModel.load()` once `winutils.exe` / Linux persistence is enabled. |
| **Submission Template & Hypothesis Testing (`banking_ml_submission.ipynb`)** | COMPLETED | Adapted from `Sample_ML_Submission_Template (1).ipynb`; executed all 9 code cells (`exec=1..9`, `errors=[]`, exit code `0`, `81,274` bytes) including 4 statistical hypothesis tests with Holm-Bonferroni correction, 3 Spark MLlib models, feature importance, and sanity check (`yes`, `P(yes)=0.7252`). | None |
| **Phase 2 Documentation** | COMPLETED | Created `documentation/eda_findings.md`, `documentation/model_evaluation.md`, `documentation/model_interpretation.md`, `documentation/spark_python_worker_diagnostics.md`, and `documentation/phase2_completion_report.md`. | None |

---

## 2. Actual Model Comparison Table (`banking_ml.ipynb`, Test Set `n = 864`)

| Model | Accuracy | Precision | Recall | F1 | ROC-AUC | Training Time (s) |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: |
| **Logistic Regression (Baseline)** | 0.7037 | 0.2079 | 0.6237 | 0.3118 | 0.7393 | 33.35 |
| **Decision Tree (Baseline)** | 0.5764 | 0.1596 | 0.6882 | 0.2591 | 0.6062 | 11.14 |
| **Random Forest (Baseline)** | 0.7708 | 0.2464 | 0.5484 | 0.3400 | 0.7284 | 24.74 |
| **Logistic Regression (Tuned)** | 0.7002 | 0.2057 | 0.6237 | 0.3093 | **0.7321** | 261.60 |
| **Decision Tree (Tuned)** | 0.6065 | 0.1707 | 0.6882 | 0.2735 | 0.6293 | 163.66 |
| **Random Forest (Tuned)** | 0.7650 | 0.2356 | 0.5269 | 0.3256 | 0.7196 | 175.69 |

---

## 3. Hypothesis Testing Results (`banking_ml_submission.ipynb`, Holm-Bonferroni `alpha = 0.05`)

| Hypothesis | Statistical Test | Statistic | Raw p-value | Holm-Adjusted p | Reject H0 |
| :--- | :--- | ---: | ---: | ---: | :--- |
| **H3: Previous Outcome vs Subscription** | Chi-Square Independence | 386.88 | 1.54e-83 | 6.16e-83 | **True** |
| **H2: Housing Loan vs Subscription** | Chi-Square Independence | 48.88 | 2.71e-12 | 8.14e-12 | **True** |
| **H1: Job vs Subscription** | Chi-Square Independence | 68.99 | 1.90e-10 | 3.80e-10 | **True** |
| **H4: Age Distribution vs Subscription** | Mann-Whitney U | 1,072,640 | 0.2740 | 0.2740 | **False** |

---

## 4. Model-Loading Status Distinction

1. **Original Trained Model Saved:** **NO** — `PipelineModel.write().overwrite().save()` failed on Windows due to missing `winutils.exe` (`HADOOP_HOME` unset), leaving `spark_pipeline_model/` empty (`spark_save_status: "WINDOWS_NATIVEIO_BLOCKED: Py4JJavaError"`). Metadata, feature schema, and metrics JSONs were saved.
2. **Original Trained Model Independently Loaded:** **NO** — Independent `PipelineModel.load('machine_learning/models/final_banking_model/spark_pipeline_model')` failed with `AnalysisException: [PATH_NOT_FOUND] ... spark_pipeline_model/metadata`.
3. **Reconstructed/Refitted Model Used for Sample Prediction:** **YES** — `machine_learning/predict_customer.py` reconstructs and fits the exact `LogisticRegression` Spark MLlib pipeline from `model_metadata.json` on the 80% training split (`seed=42`) and produces valid predictions (`yes`, `P(yes)=0.7249`).

---

## 5. Phase 1 HDFS & Hive Verification Status

Inspected via Docker (`docker images`, `docker ps -a`, `logs/`):
- **Docker Image `apache/hadoop:3.3.6`:** Present locally (`2.64GB`).
- **Docker Image `apache/hive:4.0.0`:** **Not present** locally (image pull was cancelled when transitioning to Phase 2).
- **Containers (`bank-namenode`, `bank-datanode`, `bank-hiveserver2`):** **Not created / not running.**
- **HDFS Upload & Hive Queries:** **Unverified / Not Executed** (`logs/hdfs_upload.log` and `logs/hive_query_outputs.txt` do not exist).

---

## 6. Pending Task List (Phase 1 & Phase 2)

### Phase 1 Pending
1. Pull `apache/hive:4.0.0` and run `.\hadoop\scripts\start_hadoop.ps1` to start NameNode, DataNode, and HiveServer2 containers.
2. Run `.\hadoop\scripts\upload_bank_data.ps1` to create `/banking_project/raw/` and verify `bank.csv` upload in HDFS.
3. Run `.\hive\scripts\run_hive_queries.ps1` to create `banking_analytics.bank_customers` and capture actual outputs in `logs/hive_query_outputs.txt`.

### Phase 2 Pending
1. Configure `winutils.exe` (`HADOOP_HOME`) on Windows—or run `banking_ml.ipynb` save/load inside Linux/Docker—to persist and independently load the binary Spark `PipelineModel` under `machine_learning/models/final_banking_model/spark_pipeline_model/`.
2. *(Optional)* Update `machine_learning/predict_customer.py` to load the persisted binary `PipelineModel` directly once Step 1 above is complete.
