# Project Reflection — Financial Forecasting Frontier: Distributed ML

> **Note:** Please review and replace the `[YOUR INPUT HERE]` placeholders with your own personal reflections before final submission.

---

## 1. What I Learned
- **Prompt:** Summarize your biggest technical and conceptual takeaways from building a Big Data & Spark MLlib capstone end-to-end.
- **Reflection:** `[YOUR INPUT HERE — e.g., working with PySpark DataFrames, handling class imbalance (88.5% vs 11.5%), preventing feature leakage by excluding duration, and structuring reproducible ML pipelines.]`

## 2. Most Challenging Technical Problem
- **Prompt:** Describe the hardest blocker you encountered (e.g., Windows `winutils.exe` / `NativeIO`, Spark Python worker timeouts, or tuning runtime) and how you approached it.
- **Reflection:** `[YOUR INPUT HERE]`

## 3. Diagnosing Spark Python Worker Problems
- **Prompt:** Reflect on how you isolated the `SocketTimeoutException` (checking `.venv` interpreter paths, spaces in directory names, `127.0.0.1` driver binding, and verifying with `spark/scripts/test_python_worker.py`).
- **Reflection:** `[YOUR INPUT HERE]`

## 4. Batch vs. Streaming Systems
- **Prompt:** Explain what you learned about the differences between bounded batch ML pipelines (`bank.csv`) and event-time streaming pipelines (watermarking, tumbling windows, checkpoints, and synthetic threshold alerts).
- **Reflection:** `[YOUR INPUT HERE]`

## 5. Data Parallelism & Local vs. Cluster Execution
- **Prompt:** Reflect on why `repartition(8)` was slower than `repartition(1)` on a 367 KB dataset, why `cache()` nearly halved `filter + groupBy` median latency (`0.7933s` -> `0.4136s`), and why local Spark partitions do not equal multi-node scaling.
- **Reflection:** `[YOUR INPUT HERE]`

## 6. What I Would Improve & How I Would Extend This in a Real Bank
- **Prompt:** Discuss next steps such as deploying on Linux/EMR/Dataproc to enable native `PipelineModel` persistence and live Structured Streaming checkpoints, integrating Kafka/HDFS/Hive, and adding probability calibration / drift monitoring.
- **Reflection:** `[YOUR INPUT HERE]`
