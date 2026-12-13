# Capstone Presentation Speaking Script (17 Minutes)

**Project:** Financial Forecasting Frontier: Distributed ML

---

## Suggested Timing Breakdown (Total: 17.0 Minutes)

| Section | Topic | Duration |
| :--- | :--- | ---: |
| 1 | Title & Introduction | 1.0 min |
| 2 | Business Problem | 1.0 min |
| 3 | Dataset Overview | 1.0 min |
| 4 | Data Quality & Spark EDA | 1.5 min |
| 5 | Data Preprocessing & Leakage Prevention | 1.0 min |
| 6 | ML Methodology & Class Imbalance | 1.0 min |
| 7 | Model Comparison & Hyperparameter Tuning | 1.5 min |
| 8 | Evaluation & Hypothesis Testing | 1.5 min |
| 9 | Structured Streaming Architecture | 1.0 min |
| 10 | Synthetic Event Generation | 1.0 min |
| 11 | Streaming Demonstration & Results | 1.0 min |
| 12 | Data Parallelism Experiments | 1.0 min |
| 13 | Performance Results | 1.0 min |
| 14 | Technical Challenges & Limitations | 1.0 min |
| 15 | Conclusion & Future Scope | 0.5 min |

---

## Speaking Script

### 1. Title & Introduction (1.0 min)
"Hello everyone. Today I am presenting my Almabetter capstone project: **Financial Forecasting Frontier: Distributed ML**. The goal of this project is to build an end-to-end banking analytics and term-deposit subscription prediction system using Apache Spark and PySpark, complemented by a separate Spark Structured Streaming demonstration and Spark data-parallelism experiments. Throughout this presentation, I will walk through the exact results we measured, the architectural choices we made to prevent data leakage, and the real-world Windows environment limitations we encountered and documented."

*[Transition: Let's start with the business problem.]*

### 2. Business Problem (1.0 min)
"Retail banks run direct marketing campaigns—primarily phone calls—to promote term-deposit subscriptions. Because each outreach call costs agent time and customer goodwill, and only a small fraction of customers subscribe, calling everyone uniformly is inefficient. Our business objective is to predict **before a customer is contacted** whether they are likely to subscribe to a term deposit, so marketing teams can prioritize high-propensity customers."

### 3. Dataset Overview (1.0 min)
*[Visual: Show `documentation/dataset_validation.md`]*  
"We use the UCI Bank Marketing dataset (`bank.csv`), which contains **4,521 customer records** and **17 columns**. Sixteen columns describe customer demographics, job, education, account balance, housing and personal loans, and prior campaign history. The 17th column, `y`, is our binary target: `no` for 4,000 customers (**88.48%**) and `yes` for 521 customers (**11.52%**)."

### 4. Data Quality & Spark EDA (1.5 min)
*[Visual: Show `spark/outputs/01_target_distribution.png` and `02_categorical_subscription_rates.png`]*  
"Using PySpark 4.3.0 in `banking_spark_eda.ipynb`, we verified zero null values and zero exact duplicate rows. However, several categorical columns contain literal `'unknown'` strings—most notably `poutcome` (81.95%) and `contact` (29.29%).  
Our Spark EDA uncovered clear behavioral patterns:
- Customers with a **previous campaign success** subscribed at **64.34%**, compared to 9.10% for unknown prior outcomes.
- **Retired** (23.48%) and **student** (22.62%) segments converted at more than double the overall rate.
- Customers **without** a housing loan subscribed at **15.34%** versus **8.60%** with a housing loan."

### 5. Data Preprocessing & Leakage Prevention (1.0 min)
"A critical modeling decision in `data_preprocessing.py` was **preventing post-contact feature leakage**. The `duration` column records how long the last marketing call lasted. Naturally, subscribers talk much longer—552.7 seconds on average versus 226.4 seconds for non-subscribers. However, `duration` is unknown *before* making the call. Therefore, we excluded `duration` from our primary cleaned dataset (`data/processed/bank_cleaned/`), while keeping a secondary dataset with `duration` solely to quantify the leakage effect. We also engineered `was_previously_contacted` and `pdays_clean` to handle the `-1` sentinel in `pdays`."

### 6. ML Methodology & Class Imbalance (1.0 min)
"In `banking_ml.ipynb`, we performed a stratified 80/20 train/test split using a fixed seed (`42`), keeping the test set completely untouched. Because 88.48% of records are negative, a naive model predicting all `no` would score 88.48% accuracy with 0% recall. To address this without touching the test set, we computed balanced class weights strictly on the training split (`0.5663` for `no`, `4.2722` for `yes`) and built a leakage-safe Spark MLlib `Pipeline`: `Imputer`, `StringIndexer`, `OneHotEncoder`, `VectorAssembler`, and `StandardScaler`."

### 7. Model Comparison & Hyperparameter Tuning (1.5 min)
*[Visual: Show `machine_learning/outputs/03_model_comparison.png`]*  
"We trained and compared three Spark MLlib classifiers—**Logistic Regression**, **Decision Tree**, and **Random Forest**—both as baselines and with 3-fold `CrossValidator` hyperparameter tuning on the training set.  
On the held-out test set (`n = 864`):
- **Logistic Regression (Tuned)** achieved the highest tuned **ROC-AUC of 0.7321**, with **62.37% recall** (catching 58 of 93 subscribers), **20.57% precision**, **0.3093 F1**, and **70.02% accuracy**.
- **Random Forest (Tuned)** achieved **76.50% accuracy**, **0.3256 F1**, **52.69% recall**, and **0.7196 ROC-AUC**.
- **Decision Tree (Tuned)** achieved **68.82% recall**, **0.2735 F1**, and **0.6293 ROC-AUC**."

### 8. Evaluation & Hypothesis Testing (1.5 min)
*[Visual: Show `machine_learning/outputs/02_roc_and_pr_curves.png` and `04_feature_importance.png`]*  
"We selected **Tuned Logistic Regression** as our primary model because it delivered the strongest tuned ROC-AUC (`0.7321`) and strong minority-class recall (`62.37%`). We also proved the impact of feature leakage: when `duration` was included in a secondary Random Forest run, ROC-AUC jumped artificially from `0.7196` to `0.8933`—confirming why excluding `duration` is essential for honest pre-contact evaluation.  
In `banking_ml_submission.ipynb`, we tested four business hypotheses with **Holm-Bonferroni** correction (`alpha = 0.05`). Chi-square tests confirmed statistically significant associations for **previous outcome** (`p = 6.16e-83`), **housing loan** (`p = 8.14e-12`), and **job category** (`p = 3.80e-10`), whereas the overall **age** distribution difference was not statistically significant (`Mann-Whitney U p = 0.2740`)."

### 9. Structured Streaming Architecture (1.0 min)
*[Visual: Show `documentation/system_architecture.md` Mermaid diagram]*  
"Moving to Phase 3, it is important to emphasize that `bank.csv` is a static campaign dataset—not a transaction stream. Therefore, our **Spark Structured Streaming** pipeline is completely separate from the banking ML model and operates on synthetic transaction JSON events."

### 10. Synthetic Event Generation (1.0 min)
"We built `generate_transactions.py` with a configurable random seed, batch size, and unique batch filenames. Using `seed=42`, it generates 60 reproducible synthetic events (`SYNTH-TXN-*`, `SYNTH-CUST-*`) across four JSON files in `data/streaming/incoming/`, including 8 intentionally high-value events (`>= 10,000.0`) to exercise our threshold alert logic."

### 11. Streaming Demonstration & Results (1.0 min)
*[Visual: Show `streaming/notebooks/banking_streaming_demo.ipynb` and `streaming/outputs/streaming_city_totals.png`]*  
"In `streaming_processor.py` and `test_streaming.py`, we defined an explicit `StructType` schema, parsed ISO-8601 event timestamps, applied a **2-minute watermark** and **5-minute tumbling event-time windows** grouped by city and channel, and flagged high-value events as `SYNTHETIC_HIGH_VALUE_DEMO_ALERT`—explicitly a demonstration alert, not fraud detection. Our transformation tests passed on all 20 test events (13 window rows, 2 alerts) and 60 demo events (8 alerts). I will note in the limitations section why live streaming checkpointing is blocked natively on Windows."

### 12. Data Parallelism Experiments (1.0 min)
"To study Spark's execution mechanics, `partition_analysis.py` loaded `bank.csv` (initially 1 partition of 4,521 rows) and demonstrated `repartition(4)`, `repartition(8)`, `coalesce(2)`, `cache()`/`unpersist()`, and `explain()` physical plans."

### 13. Performance Results (1.0 min)
*[Visual: Show `parallelism/outputs/parallelism_benchmark.png` and `parallelism/outputs/performance_comparison.csv`]*  
"In `performance_comparison.py`, we ran a warm-up plus 5 repeated measurements per scenario:
- **Over-partitioning** a small 367 KB dataset from 1 to 8 partitions *increased* median `groupBy` time from **0.9698s** (`repartition(1)`) to **4.7435s** (`repartition(8)`) due to shuffle and task-scheduling overhead.
- **`coalesce(2)` on cached 8-partition data** achieved a median of **0.4422s**, while `repartition(4)` `filter + groupBy` measured **0.8632s** cached vs. **0.5244s** uncached, showing how small-data local JVM variance affects micro-benchmarks.
- Because these ran on `local[*]`, they demonstrate local Spark partitioning mechanics rather than multi-node cluster scaling."

### 14. Technical Challenges & Limitations (1.0 min)
"Let me be transparent about three technical limitations on this Windows 11 host:
1. **Hadoop `winutils.exe` / `NativeIO`:** Because `HADOOP_HOME` and `winutils.exe` are absent on Windows, Spark's native `PipelineModel.write().save()` and live Structured Streaming file-source/checkpointing fail at Hadoop's `RawLocalFileSystem` layer. Consequently, `predict_customer.py` reconstructs and refits the Logistic Regression pipeline from `model_metadata.json` rather than loading a binary `PipelineModel`.
2. **Spark Python Worker Path Spaces:** Our project path contains spaces, which initially caused `SocketTimeoutException` until we explicitly bound `PYSPARK_PYTHON`, `PYSPARK_DRIVER_PYTHON`, `spark.pyspark.python`, `spark.pyspark.driver.python`, and `127.0.0.1` driver host.
3. **HDFS & Hive Containers:** Docker Compose configurations and HiveQL scripts are ready, but `apache/hive:4.0.0` was not pulled and the containers were not started."

### 15. Conclusion & Future Scope (0.5 min)
"In summary, we delivered a leakage-safe Spark MLlib classification pipeline, statistical hypothesis testing, synthetic Structured Streaming transformations, and controlled data-parallelism benchmarks. In a production Linux or cloud environment (such as EMR or Dataproc), the exact same codebase can persist binary Spark `PipelineModel` artifacts, run continuous Structured Streaming checkpoints, and scale across multi-node clusters. Thank you!"
