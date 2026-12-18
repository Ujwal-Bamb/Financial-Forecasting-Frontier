# Execution Guide (Windows PowerShell via `X:\` and Linux Docker)

## 1. Windows PowerShell Environment Setup

```powershell
# Map X: drive to avoid path-with-spaces issues in Spark
subst X: /D 2>$null
subst X: "C:\Almabetter\Projects\Financial Forecasting Frontier"
Set-Location X:\

# Configure Spark loopback environment
$env:PYSPARK_PYTHON = "X:\.venv\Scripts\python.exe"
$env:PYSPARK_DRIVER_PYTHON = "X:\.venv\Scripts\python.exe"
$env:SPARK_HOME = "X:\.venv\Lib\site-packages\pyspark"
$env:SPARK_LOCAL_IP = "127.0.0.1"
$env:SPARK_LOCAL_HOSTNAME = "localhost"
```

## 2. Module Execution Commands (Official Five-Part Order)

### Part 1 — Hadoop and Hive

```powershell
# Local Python MapReduce verification (H1 example)
Get-Content X:\data\raw\bank.csv | X:\.venv\Scripts\python.exe X:\hadoop\mapreduce\mr1_avg_balance_by_job.py mapper | Sort-Object | X:\.venv\Scripts\python.exe X:\hadoop\mapreduce\mr1_avg_balance_by_job.py reducer

# HiveServer2 Beeline execution (when bank-hiveserver2 container is running)
docker exec bank-hiveserver2 beeline -u "jdbc:hive2://localhost:10000" -f /tmp/queries_nobom.sql
```

### Part 2 — Spark EDA

```powershell
X:\.venv\Scripts\python.exe -m nbconvert --to notebook --execute --inplace X:\spark\notebooks\Exploratory_Data_Analysis_with_Apache_Spark.ipynb --ExecutePreprocessor.kernel_name=banking_venv_x
X:\.venv\Scripts\python.exe X:\spark\scripts\spark_eda_tasks.py
```

### Part 3 — Spark ML

```powershell
X:\.venv\Scripts\python.exe X:\spark\scripts\data_preprocessing.py
X:\.venv\Scripts\python.exe -m nbconvert --to notebook --execute --inplace X:\machine_learning\notebooks\Predictive_Modeling_for_Banking_Trends.ipynb --ExecutePreprocessor.kernel_name=banking_venv_x --ExecutePreprocessor.timeout=600

# Live Spark PipelineModel persistence and standalone inference in Linux Docker
docker run --rm -v "C:\Almabetter\Projects\Financial Forecasting Frontier:/workspace" -w /workspace banking-spark:4.3.0-python3.11 python /workspace/machine_learning/predict_customer.py
```

### Part 4 — Data Parallelism

```powershell
X:\.venv\Scripts\python.exe X:\parallelism\scripts\partition_analysis.py
X:\.venv\Scripts\python.exe X:\parallelism\scripts\performance_comparison.py
X:\.venv\Scripts\python.exe X:\parallelism\scripts\parallelism_tasks.py
X:\.venv\Scripts\python.exe -m nbconvert --to notebook --execute --inplace X:\parallelism\notebooks\Efficient_Data_Handling_through_Data_Parallelism.ipynb --ExecutePreprocessor.kernel_name=banking_venv_x
```

### Part 5 — Real-Time Streaming

```powershell
# Windows micro-batch verification
X:\.venv\Scripts\python.exe X:\streaming\scripts\test_streaming.py
X:\.venv\Scripts\python.exe X:\streaming\scripts\bank_chunk_stream_simulator.py
X:\.venv\Scripts\python.exe -m nbconvert --to notebook --execute --inplace X:\streaming\notebooks\Real_Time_Transaction_Analysis.ipynb --ExecutePreprocessor.kernel_name=banking_venv_x

# Genuine Structured Streaming + 22-stage ML scoring in Linux Docker
docker run --rm -v "C:\Almabetter\Projects\Financial Forecasting Frontier:/workspace" -w /workspace -e SPARK_LOCAL_IP=127.0.0.1 -e SPARK_LOCAL_HOSTNAME=localhost banking-spark:4.3.0-python3.11 python /workspace/streaming/scripts/streaming_processor.py --input-dir /workspace/data/streaming/bank_chunks --checkpoint-dir /workspace/data/streaming/checkpoints
```
