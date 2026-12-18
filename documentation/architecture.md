# System Architecture

```mermaid
flowchart TB
    Data["data/raw/bank.csv<br/>(4,521 rows x 17 cols)"] --> P1["Part 1: Hadoop & Hive<br/>HDFS (/banking_project/raw/bank.csv)<br/>mr1..mr5.py (H1-H2 Docker, H1-H5 Local)<br/>hive_queries.sql (Q1-Q9 Docker)"]
    Data --> P2["Part 2: Spark EDA<br/>Exploratory_Data_Analysis_with_Apache_Spark.ipynb + spark_eda_tasks.py<br/>-> spark/outputs/ (6 PNGs)"]
    Data --> P3["Part 3: Spark ML<br/>data_preprocessing.py (excludes duration)<br/>-> Predictive_Modeling_for_Banking_Trends.ipynb (LR, DT, RF + CV)<br/>-> Docker 22-stage spark_pipeline_model -> predict_customer.py"]
    Data --> P4["Part 4: Data Parallelism<br/>partition_analysis.py + performance_comparison.py<br/>+ parallelism_tasks.py (psutil)"]
    Data --> P5["Part 5: Real-Time Streaming<br/>bank_chunk_stream_simulator.py + streaming_processor.py<br/>-> Docker readStream (bank_1m, bank_job_agg, bank_10s, bank_predictions)"]
```
