# Capstone Submission Checklist

**Project:** Financial Forecasting Frontier: Distributed ML  
**Date:** 2026-12-11

**Status Legend:** `Complete` | `Partially complete` | `Blocked` | `Not applicable`

---

## Phase 1 — Environment & Big Data Infrastructure

| Item | Status | Notes / Evidence |
| :--- | :--- | :--- |
| Environment audit | Complete | `documentation/environment_audit.md` |
| Dataset validation | Complete | `documentation/dataset_validation.md` (`4,521` rows × `17` cols) |
| Project structure | Complete | All folders, `.venv`, `requirements.txt`, `.gitignore`, `README.md` |
| HDFS configuration | Complete | `hadoop/configuration/{docker-compose.yml,core-site.xml,hdfs-site.xml}`, `hadoop/scripts/*.ps1` |
| HDFS upload | Blocked | Containers not started (`apache/hive:4.0.0` not pulled; `/banking_project/raw/` unverified) |
| Hive database | Blocked | `hive/sql/create_database.sql` created; not executed against HiveServer2 |
| Hive table | Blocked | `hive/sql/create_table.sql` created; not executed |
| Hive analytical queries | Blocked | `hive/sql/analytical_queries.sql` created; not executed |

---

## Phase 2 — Distributed EDA & Spark MLlib

| Item | Status | Notes / Evidence |
| :--- | :--- | :--- |
| Spark EDA | Complete | `spark/notebooks/banking_spark_eda.ipynb`, 5 charts in `spark/outputs/`, `documentation/eda_findings.md` |
| Preprocessing | Complete | `spark/scripts/data_preprocessing.py`, `data/processed/bank_cleaned/` (no `duration`) |
| MLlib pipelines | Complete | `Imputer`, `StringIndexer`, `OneHotEncoder`, `VectorAssembler`, `StandardScaler`, `Pipeline` |
| Model comparison | Complete | Baseline + Tuned LR, DT, RF (`machine_learning/outputs/model_comparison.csv`) |
| Hyperparameter tuning | Complete | 3-fold `CrossValidator` on training data only (`banking_ml.ipynb`) |
| Evaluation metrics | Complete | Accuracy, Precision, Recall, F1, ROC-AUC, Confusion Matrices, ROC/PR curves |
| Hypothesis testing | Complete | 4 tests with Holm-Bonferroni correction (`banking_ml_submission.ipynb`) |
| Submission notebook | Complete | `machine_learning/notebooks/banking_ml_submission.ipynb` (all 9 code cells passed) |
| Prediction script | Partially complete | `machine_learning/predict_customer.py` runs in Spark, but reconstructs/refits LR from metadata |
| Saved model persistence | Blocked | Windows `winutils.exe` / `NativeIO` blocked `PipelineModel.write().save()`; JSON metadata saved |
| Independent model loading | Blocked | `PipelineModel.load()` fails with `PATH_NOT_FOUND` on `spark_pipeline_model/metadata` |

---

## Phase 3 — Structured Streaming, Data Parallelism & Delivery

| Item | Status | Notes / Evidence |
| :--- | :--- | :--- |
| Synthetic data generator | Complete | `streaming/scripts/generate_transactions.py` (`seed=42`, 60 events, 4 files) |
| Structured Streaming processor | Partially complete | `streaming/scripts/streaming_processor.py` implemented; transformation logic verified, live file-source/checkpointing blocked on Windows without `winutils.exe`/`hadoop.dll` |
| Streaming tests | Complete | `streaming/scripts/test_streaming.py` executed cleanly (`exit code 0`) |
| Streaming results | Complete | `documentation/streaming_results.md`, `streaming/outputs/*.csv` |
| Partition analysis | Complete | `parallelism/scripts/partition_analysis.py`, `parallelism/outputs/partition_distribution.csv`, `physical_plan.txt` |
| Performance comparison | Complete | `parallelism/scripts/performance_comparison.py`, `parallelism/outputs/performance_comparison.csv` |
| Parallelism notebook | Complete | `parallelism/notebooks/data_parallelism_experiment.ipynb` |
| Streaming notebook | Complete | `streaming/notebooks/banking_streaming_demo.ipynb` |
| Architecture diagram | Complete | `documentation/system_architecture.md` (Mermaid diagram) |
| Final report | Complete | `documentation/final_project_report.md` |
| Reflection | Complete | `documentation/project_reflection.md` (with personal input placeholders) |
| Presentation outline | Complete | `presentation/presentation_outline.md` |
| Presentation script | Complete | `presentation/presentation_script.md` (17-minute script) |
| README | Complete | `README.md` updated with verified `X:` drive commands & limitations |

---

## Final Manual Tasks (User Action Required)

- [ ] Review personal reflection (`documentation/project_reflection.md`) and fill `[YOUR INPUT HERE]` placeholders.
- [ ] Review final report (`documentation/final_project_report.md`).
- [ ] Review presentation script (`presentation/presentation_script.md`).
- [ ] Record presentation of at least 15 minutes.
- [ ] Verify presentation recording audio/video.
- [ ] Upload required files to Google Drive personally.
- [ ] Configure sharing permissions.
- [ ] Submit through the Almabetter portal personally.
