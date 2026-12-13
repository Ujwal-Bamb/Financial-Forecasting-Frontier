# Final Project Report — Financial Forecasting Frontier: Distributed ML

**Track:** Almabetter Masters in Data Science — Module 2 Capstone  
**Date:** 2026-12-11  
**Workspace:** `C:\Almabetter\Projects\Financial Forecasting Frontier`

---

## 1. Executive Summary
This project delivers an end-to-end banking customer analytics and term-deposit subscription prediction system using **Apache Spark 4.3.0 (PySpark)** and **Spark MLlib**, paired with an independent **Spark Structured Streaming** demonstration on synthetic transaction events and **Spark Data Parallelism** benchmarks. On the UCI Bank Marketing dataset (`4,521` records, `17` columns), a leakage-safe, class-weighted **Tuned Logistic Regression** pipeline achieved `0.7321` ROC-AUC and `62.37%` minority-class recall.

## 2. Introduction
Retail banks rely on direct marketing campaigns to convert deposit prospects, but conversion rates are low (`11.52%`) and manual outreach is expensive. Data-driven propensity scoring enables targeted outreach before a call is placed.

## 3. Problem Statement
Predict **pre-contact** whether a bank customer will subscribe to a term deposit (`y = yes` vs. `no`) using demographic, financial, and prior-campaign attributes—without leaking post-contact call duration.

## 4. Objectives
1. Audit and configure a reproducible Big Data Python/Spark environment (Phase 1).
2. Validate data quality, perform distributed Spark EDA, and engineer a leakage-safe Spark MLlib pipeline (Phase 2).
3. Train, tune, evaluate, and interpret Logistic Regression, Decision Tree, and Random Forest models (Phase 2).
4. Demonstrate Spark Structured Streaming on separate synthetic transaction events and measure Spark data-parallelism behavior (Phase 3).

## 5. Dataset Description
- **Source:** `data/raw/bank.csv` (`4,521` rows × `17` columns; `7` numerical, `9` categorical, `1` binary target `y`).
- **Target Distribution:** `no` = `4,000` (`88.48%`), `yes` = `521` (`11.52%`).

## 6. Data Validation
Executed via `spark/scripts/inspect_bank_data.py` (`documentation/dataset_validation.md`): `0` nulls, `0` exact duplicates, exact 17-column schema match. Literal `'unknown'` values appear in `poutcome` (`3,705`), `contact` (`1,324`), `education` (`187`), and `job` (`38`).

## 7. Exploratory Data Analysis
Executed in `spark/notebooks/banking_spark_eda.ipynb` (`documentation/eda_findings.md`, 5 charts in `spark/outputs/`):
- **Previous Outcome (`poutcome = success`):** `64.34%` subscription rate vs. `9.10%` for `unknown`.
- **Job:** `retired` (`23.48%`) and `student` (`22.62%`) convert highest; `blue-collar` (`7.29%`) lowest.
- **Loans:** Customers without housing loans (`15.34%` vs. `8.60%`) or personal loans (`12.48%` vs. `6.22%`) subscribe at nearly double the rate.

## 8. Data Preprocessing
Implemented in `spark/scripts/data_preprocessing.py`:
- Trimmed/lowercased string columns, enforced integer types, validated `age >= 18` and `campaign >= 1`.
- Engineered `was_previously_contacted` and `pdays_clean` for `pdays == -1`.
- **Leakage Prevention:** Excluded `duration` from `data/processed/bank_cleaned/` (saved `data/processed/bank_cleaned_with_duration/` only for leakage comparison).

## 9. Feature Engineering
Implemented inside `machine_learning/notebooks/banking_ml.ipynb` using Spark MLlib `Pipeline`:
- `Imputer` (median) -> `StringIndexer` (`handleInvalid="keep"`) -> `OneHotEncoder` (`dropLast=True`) -> `VectorAssembler` -> `StandardScaler` (`withMean=True`, `withStd=True`).
- Fit strictly on the 80% stratified training split (`seed=42`).

## 10. Machine Learning Methodology
- **Class Imbalance:** Training-only balanced class weights (`w0 = 0.5663`, `w1 = 4.2722`) passed via `weightCol="classWeight"`. Test set kept unmodified.
- **Algorithms:** `LogisticRegression`, `DecisionTreeClassifier`, `RandomForestClassifier` with 3-fold `CrossValidator` tuning on training data only.

## 11. Model Comparison
Measured on the untouched 20% stratified test set (`n = 864`: `771` `no`, `93` `yes`):

| Model | Accuracy | Precision | Recall | F1 | ROC-AUC | Training Time (s) |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: |
| Logistic Regression (Baseline) | 0.7037 | 0.2079 | 0.6237 | 0.3118 | 0.7393 | 33.35 |
| Decision Tree (Baseline) | 0.5764 | 0.1596 | 0.6882 | 0.2591 | 0.6062 | 11.14 |
| Random Forest (Baseline) | 0.7708 | 0.2464 | 0.5484 | 0.3400 | 0.7284 | 24.74 |
| **Logistic Regression (Tuned)** | **0.7002** | **0.2057** | **0.6237** | **0.3093** | **0.7321** | **261.60** |
| Decision Tree (Tuned) | 0.6065 | 0.1707 | 0.6882 | 0.2735 | 0.6293 | 163.66 |
| Random Forest (Tuned) | 0.7650 | 0.2356 | 0.5269 | 0.3256 | 0.7196 | 175.69 |

## 12. Model Evaluation
- **Why Accuracy Alone Fails:** Predicting all `no` yields `88.48%` accuracy with `0%` recall.
- **Selected Model:** `Logistic Regression (Tuned)` (`ROC-AUC = 0.7321`, `Recall = 0.6237`).
- **Leakage Proof:** Including `duration` in Random Forest artificially inflated ROC-AUC from `0.7196` to `0.8933` (`F1 = 0.5382`).

## 13. Hypothesis Testing
Executed in `machine_learning/notebooks/banking_ml_submission.ipynb` with **Holm-Bonferroni** correction (`alpha = 0.05`):
- `poutcome` vs `y`: Chi-Square = `386.88`, adjusted `p = 6.16e-83` (Reject H0).
- `housing` vs `y`: Chi-Square = `48.88`, adjusted `p = 8.14e-12` (Reject H0).
- `job` vs `y`: Chi-Square = `68.99`, adjusted `p = 3.80e-10` (Reject H0).
- `age` vs `y`: Mann-Whitney U = `1,072,640`, adjusted `p = 0.2740` (Fail to reject H0).

## 14. Spark Structured Streaming Implementation
Implemented in `streaming/scripts/streaming_processor.py` with an explicit 9-field `StructType` schema, `to_timestamp` parsing, `2-minute` watermark, `5-minute` tumbling windows grouped by `(city, channel)`, and `SYNTHETIC_HIGH_VALUE_DEMO_ALERT` (`>= 10,000.0`).

## 15. Synthetic Transaction Generation
Implemented in `streaming/scripts/generate_transactions.py` (`seed=42`, `60` synthetic events across `4` JSON files in `data/streaming/incoming/`, `8` high-value events `>= 10,000.0`). Completely separate from `bank.csv`.

## 16. Streaming Results
Verified in `streaming/scripts/test_streaming.py` and `streaming/notebooks/banking_streaming_demo.ipynb` (`documentation/streaming_results.md`):
- Schema parsing, 5-minute window aggregations (`13` rows on 20 test events, sum = `20`), and threshold alerts (`2` alerts on 20 test events; `8` alerts on 60 demo events) passed.
- Live file-source/checkpointing (`readStream.json` / `checkpointLocation`) is **blocked on Windows** without `winutils.exe`/`hadoop.dll`.

## 17. Data Parallelism Experiments
Implemented in `parallelism/scripts/partition_analysis.py` and `parallelism/notebooks/data_parallelism_experiment.ipynb`:
- `initial_csv_read`: `1` partition (`4,521` rows); `repartition(4)`: `1130/1131/1130/1130`; `repartition(8)`: `565–566` per partition; `coalesce(2)`: `2261/2260`.

## 18. Performance Comparison
Measured in `parallelism/scripts/performance_comparison.py` (warm-up + 5 repeats, `local[*]`, saved to `parallelism/outputs/performance_comparison.csv`):
- `repartition_1_groupby_uncached`: median `0.9698s` (`min=0.5875s`, `max=1.3702s`)
- `repartition_2_groupby_uncached`: median `2.8916s`
- `repartition_4_groupby_uncached`: median `3.9067s`
- `repartition_8_groupby_uncached`: median `4.7435s` (over-partitioning shuffle/scheduling overhead on a 367 KB dataset)
- `coalesce_8_to_2_cached`: median `0.4422s` (`min=0.3481s`, `max=0.7282s`)
- `repartition_4_filter_groupby_cached`: median `0.8632s` vs. `uncached`: `0.5244s` (demonstrating that on a 367 KB dataset on Windows `local[*]`, local JVM/cache-serialization variance can outweigh caching gains for single-pass queries).

## 19. System Architecture
See `documentation/system_architecture.md` for the Mermaid diagram separating the Batch ML pipeline, independent Synthetic Streaming pipeline, and Data Parallelism experiments.

## 20. Technical Challenges
1. **Windows `winutils.exe` / `NativeIO`:** Blocked native Spark `PipelineModel.write()`/`load()`, native Spark Parquet writes (resolved via PyArrow fallback), and live Structured Streaming file-source/checkpointing.
2. **Spaces in Project Path (`Financial Forecasting Frontier`):** Resolved via `subst X:` drive mapping and `spark/scripts/spark_utils.py`.
3. **Hostname with Underscores (`Jay_Guru_Ganesh.mshome.net`):** Resolved via `127.0.0.1` driver binding and `SPARK_LOCAL_HOSTNAME=localhost`.

## 21. Limitations
- HDFS/Hive Docker containers were not started (`apache/hive:4.0.0` not pulled).
- Original binary `PipelineModel` was not saved on Windows; `predict_customer.py` reconstructs and refits Logistic Regression from `model_metadata.json`.
- Live Structured Streaming checkpointing is blocked on Windows without `winutils.exe`/`hadoop.dll`.
- All Spark runs executed on `local[*]`/`local[2]` on one machine, not a multi-node cluster.

## 22. Future Improvements
- Run the identical codebase on Linux/Docker/EMR/Dataproc to enable native `PipelineModel` persistence, live Structured Streaming checkpoints, and multi-node scaling.
- Start the Docker Compose HDFS/Hive stack to complete Phase 1 ingestion verification.

## 23. Conclusion
The project successfully delivers a reproducible, leakage-safe Spark MLlib banking prediction pipeline, statistical hypothesis testing, synthetic Structured Streaming transformations, and controlled data-parallelism benchmarks, with all Windows environment limitations transparently documented.
