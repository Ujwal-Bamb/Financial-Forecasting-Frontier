# Official Requirement-by-Requirement Gap Audit

**Project:** Financial Forecasting Frontier: Distributed ML
**Allowed Statuses:** `COMPLETE` | `PARTIAL` | `NOT IMPLEMENTED` | `BLOCKED` | `NOT VERIFIED`
**Total Identifiers:** `74` (`H1`–`H5`, `Q1`–`Q13`, `E1`–`E18`, `M1`–`M14`, `P1`–`P12`, `S1`–`S12`)

## Part 1: Hadoop and Hive (`H1`–`H5`, `Q1`–`Q13`)

| ID | Requirement | File / Section | Status | Evidence / Notes |
| :--- | :--- | :--- | :--- | :--- |
| `H1` | MapReduce: Avg balance by `job` | `hadoop/mapreduce/mr1_avg_balance_by_job.py` | **COMPLETE** | `hadoop/outputs/cluster_mr1_output.txt` (`bank-namenode` exit `0`) |
| `H2` | MapReduce: Housing loan count by `education` | `hadoop/mapreduce/mr2_housing_by_education.py` | **COMPLETE** | `hadoop/outputs/cluster_mr2_output.txt` (`bank-namenode` exit `0`) |
| `H3` | MapReduce: Monthly contacts & `y` counts | `hadoop/mapreduce/mr3_monthly_subscription.py` | **PARTIAL** | Local output verified; `mr3_EXIT=0` in Docker before host restart |
| `H4` | MapReduce: Avg duration by `poutcome` | `hadoop/mapreduce/mr4_avg_duration_by_poutcome.py` | **PARTIAL** | Local output verified; Docker cluster run pending manual retry |
| `H5` | MapReduce: Age bracket vs. balance | `hadoop/mapreduce/mr5_age_vs_balance.py` | **PARTIAL** | Local output verified; Docker cluster run pending manual retry |
| `Q1` | Hive DB `banking_data` & `client_info` table | `hive/sql/hive_queries.sql` | **COMPLETE** | Verified `4,521` rows in `bank-hiveserver2` |
| `Q2` | Basic count & sample rows | `hive/sql/hive_queries.sql` | **COMPLETE** | `hive/outputs/hive_batch_a_results.txt` |
| `Q3` | Filter married clients with personal loan | `hive/sql/hive_queries.sql` | **COMPLETE** | `hive/outputs/hive_batch_a_results.txt` |
| `Q4` | Top 10 clients by balance | `hive/sql/hive_queries.sql` | **COMPLETE** | `hive/outputs/hive_batch_a_results.txt` (`71,188` max) |
| `Q5` | Average age by `job` | `hive/sql/hive_queries.sql` | **COMPLETE** | `hive/outputs/hive_batch_a_results.txt` (`retired: 61.87`) |
| `Q6` | Defaulted clients by `education` | `hive/sql/hive_queries.sql` | **COMPLETE** | `hive/outputs/hive_batch_a_results.txt` (`secondary: 46`) |
| `Q7` | Top 5 jobs by avg balance & subscription % | `hive/sql/hive_queries.sql` | **COMPLETE** | `hive/outputs/hive_batch_a_results.txt` (`retired: 23.48%`) |
| `Q8` | Month with most contacts & success rate | `hive/sql/hive_queries.sql` | **COMPLETE** | `hive/outputs/hive_batch_a_results.txt` (`may: 1398, 6.65%`) |
| `Q9` | Correlation between `age` and `balance` | `hive/sql/hive_queries.sql` | **COMPLETE** | `hive/outputs/hive_batch_a_results.txt` (`0.0838`) |
| `Q10` | Year-over-year contact trends | `hive/sql/hive_queries.sql` | **BLOCKED** | `bank.csv` has no `year` column (`day` and `month` only) |
| `Q11` | Yearly balance anomalies by education | `hive/sql/hive_queries.sql` | **BLOCKED** | `bank.csv` has no `year` column |
| `Q12` | Subscription rate by `poutcome` | `hive/sql/hive_queries.sql` | **NOT VERIFIED** | Pending manual Beeline run after transient Tez DNS error |
| `Q13` | Average contact duration by `y` | `hive/sql/hive_queries.sql` | **NOT VERIFIED** | Pending manual Beeline run |

## Part 2: Spark EDA (`E1`–`E18`)

| ID | Requirement | File / Section | Status | Evidence / Notes |
| :--- | :--- | :--- | :--- | :--- |
| `E1`–`E18` | All 18 Spark EDA requirements (schema, `balance > 1000`, `quarter`, `job` avg/median, marital counts, `age_group` UDF, education %, top 3 default jobs, string ops, job bar chart, peak month, avg duration, `age`-`balance` corr, credit default proportion/chart, contact success, Spark SQL temp view, duration leakage note, findings) | `spark/notebooks/Exploratory_Data_Analysis_with_Apache_Spark.ipynb` (`46` cells), `spark/scripts/spark_eda_tasks.py` | **COMPLETE** | `spark/outputs/01..06_*.png`, `spark/outputs/eda_results.txt`, `documentation/eda_findings.md` |

## Part 3: Spark ML (`M1`–`M14`)

| ID | Requirement | File / Section | Status | Evidence / Notes |
| :--- | :--- | :--- | :--- | :--- |
| `M1`–`M2` | Data loading, schema, missing-value strategy | `Predictive_Modeling_for_Banking_Trends.ipynb` (Cells 4–6), `data_preprocessing.py` | **COMPLETE** | `0` nulls, `0` duplicates, `Imputer` configured |
| `M3` | Outlier analysis & retention rationale | `Predictive_Modeling_for_Banking_Trends.ipynb` (Cells 4–6), `Exploratory_Data_Analysis_with_Apache_Spark.ipynb` | **COMPLETE** | IQR quantified; raw extreme values retained intentionally |
| `M4`–`M6` | `duration` leakage exclusion, `pdays` cleaning, stratified 80/20 split | `Predictive_Modeling_for_Banking_Trends.ipynb` (Cells 4–5, 13–15) | **COMPLETE** | `Train=3662`, `Test=859`, training-only class weights |
| `M7`–`M9` | `StringIndexer`, `OneHotEncoder`, `VectorAssembler`, `StandardScaler`, 3 baselines | `Predictive_Modeling_for_Banking_Trends.ipynb` (Cells 13–18) | **COMPLETE** | LR, DT, RF baseline metrics logged |
| `M10`–`M11` | `ParamGridBuilder` + 3-fold `CrossValidator` & evaluation metrics | `Predictive_Modeling_for_Banking_Trends.ipynb` (Cells 19–34) | **COMPLETE** | `machine_learning/outputs/model_comparison.csv` & 4 PNGs |
| `M12`–`M13` | Feature importance / coefficients & secondary `duration` leakage demo | `Predictive_Modeling_for_Banking_Trends.ipynb` (Cells 35–40) | **COMPLETE** | `feature_importance.csv`; `duration` inflates ROC-AUC to `0.8905` |
| `M14` | `22`-stage `PipelineModel` persistence & standalone prediction | `train_and_persist_banking_model.py`, `predict_customer.py`, `Predictive_Modeling_for_Banking_Trends.ipynb` (Cells 41–44) | **COMPLETE** | Verified in Docker (`banking-spark:4.3.0-python3.11`); Windows kernel validates metadata |

## Part 4: Data Parallelism (`P1`–`P12`)

| ID | Requirement | File / Section | Status | Evidence / Notes |
| :--- | :--- | :--- | :--- | :--- |
| `P1`–`P4` | Load dataset, inspect rows, `repartition(4)`/`(8)`, `coalesce(2)` | `Efficient_Data_Handling_through_Data_Parallelism.ipynb`, `partition_analysis.py` | **COMPLETE** | `parallelism/outputs/partition_distribution.csv` |
| `P5`–`P6` | Parallel avg balance by `job` & physical plan inspection | `partition_analysis.py`, `Efficient_Data_Handling_through_Data_Parallelism.ipynb` | **COMPLETE** | `parallelism/outputs/physical_plan.txt` |
| `P7` | Top 5 age groups by loan counts | `parallelism_tasks.py` | **PARTIAL** | `30-39: 1237`; `bank.csv` has binary `housing`/`loan` flags, not numeric loan amounts |
| `P8`–`P9` | `repartition` vs. `coalesce` vs. cached timing benchmarks | `performance_comparison.py` | **COMPLETE** | `parallelism/outputs/performance_comparison.csv` |
| `P10`–`P12` | Partitioned LR (`ROC-AUC = 0.7130`), `psutil` monitoring, `ThreadPoolExecutor` scheduling | `parallelism_tasks.py`, `Efficient_Data_Handling_through_Data_Parallelism.ipynb` | **COMPLETE** | `parallelism/outputs/resource_monitoring.csv`, `parallelism_results.txt` |

## Part 5: Real-Time Streaming (`S1`–`S12`)

| ID | Requirement | File / Section | Status | Evidence / Notes |
| :--- | :--- | :--- | :--- | :--- |
| `S1`–`S3` | Chunked `bank.csv` generation, explicit schema, simulated `event_timestamp` | `bank_chunk_stream_simulator.py`, `streaming_processor.py` | **COMPLETE** | `3` chunks × `100` rows in `data/streaming/bank_chunks/` |
| `S4`–`S6` | Job avg balance/duration, `10s` & `1m` windows, high-balance anomaly rule | `streaming_processor.py`, `test_streaming.py` | **COMPLETE** | `streaming/outputs/*.csv` & `logs/docker_streaming_ml.log` |
| `S7`–`S9` | Persisted `22`-stage ML scoring (`duration` excluded), invalid-record rejection, `vector_to_array` probs | `streaming_processor.py`, `Real_Time_Transaction_Analysis.ipynb` (Cells 4–5) | **COMPLETE** | `bank_predictions` checkpoint & `docker_streaming_ml.log` |
| `S10`–`S12` | Controlled late-event watermark demo, Docker `availableNow=True`, independent checkpoint recovery | `streaming_processor.py`, `Real_Time_Transaction_Analysis.ipynb` (Cells 6–11) | **COMPLETE** | `numRowsDroppedByWatermark = 1`; `bank_1m`, `bank_job_agg`, `bank_10s`, `bank_predictions` verified |
