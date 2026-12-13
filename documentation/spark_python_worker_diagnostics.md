# Spark Python Worker Connection Diagnostics

**Project:** Financial Forecasting Frontier: Distributed ML  
**Date:** 2026-12-11  
**Workspace:** `C:\Almabetter\Projects\Financial Forecasting Frontier`

---

## 1. Environment & Interpreter Verification

- **`.venv\Scripts\python.exe` Exists:** `True`
- **`sys.executable`:** `C:\Almabetter\Projects\Financial Forecasting Frontier\.venv\Scripts\python.exe`
- **Python Version:** `3.13.8 (tags/v3.13.8:a15ae61, Oct  7 2025, 12:34:25) [MSC v.1944 64 bit (AMD64)]`
- **PySpark Version:** `4.3.0`
- **pandas Version:** `3.1.2`
- **NumPy Version:** `2.5.5`
- **PyArrow Version:** `26.0.1`

---

## 2. Root Cause of Earlier `SocketTimeoutException`

1. **Missing `spark.pyspark.python` / `spark.pyspark.driver.python` and Python-worker mismatch:**
   - Earlier runs of `machine_learning/predict_customer.py` did not set `spark.pyspark.python` and `spark.pyspark.driver.python` in `SparkSession.builder` and only used `os.environ.setdefault(...)`.
   - When Spark's JVM spawned a Python worker (`PythonWorkerFactory.createSimpleWorker`) for `spark.createDataFrame(...)`, the worker fell back to the WindowsApps stub (`Python was not found; run without arguments to install from the Microsoft Store`), causing `java.net.SocketTimeoutException: Timed out while waiting for the Python worker to connect back`.
2. **Windows Hostname with Underscores:**
   - The host machine name contains underscores (`Jay_Guru_Ganesh.mshome.net`), which causes `Invalid Spark URL` unless `spark.driver.host` and `spark.driver.bindAddress` are explicitly bound to `127.0.0.1`.
3. **Spaces in Project Path (`Financial Forecasting Frontier`):**
   - When `find_spark_home.py` / `spark-submit.cmd` probes `PYSPARK_PYTHON` via `cmd`, it emits a benign warning (`'Forecasting' is not recognized as an internal or external command`), but Spark's Java `ProcessBuilder` launches `sys.executable` directly when `PYSPARK_PYTHON`, `PYSPARK_DRIVER_PYTHON`, `spark.pyspark.python`, and `spark.pyspark.driver.python` are all explicitly configured to `sys.executable`.

---

## 3. Minimal Spark Python Worker Test (`spark/scripts/test_python_worker.py`)

Configuration applied before `SparkSession.builder`:
- `os.environ["PYSPARK_PYTHON"] = sys.executable`
- `os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable`
- `.config("spark.driver.host", "127.0.0.1")`
- `.config("spark.driver.bindAddress", "127.0.0.1")`
- `.config("spark.pyspark.python", sys.executable)`
- `.config("spark.pyspark.driver.python", sys.executable)`

**Execution Output (`.\.venv\Scripts\python.exe spark\scripts\test_python_worker.py`):**
- Exit Code: `0`
- `RDD map() result: [(1, 1), (2, 4), (3, 9), (4, 16), (5, 25)]`
- `DataFrame result: [(2, 'beta'), (3, 'gamma')]`
- `SUCCESS: Minimal Spark Python worker test passed.`

---

## 4. Prediction Workflow Verification (`machine_learning/predict_customer.py`)

Updated `machine_learning/predict_customer.py` with the same explicit `PYSPARK_PYTHON`, `PYSPARK_DRIVER_PYTHON`, `spark.pyspark.python`, and `spark.pyspark.driver.python` settings.

**Execution Output (`.\.venv\Scripts\python.exe machine_learning\predict_customer.py`):**
- Exit Code: `0`
- `Input Features: {"age": 20, "job": "student", "marital": "single", "education": "secondary", "default": "no", "balance": 502, "housing": "no", "loan": "no", "contact": "cellular", "day": 30, "month": "apr", "campaign": 1, "pdays": -1, "previous": 0, "poutcome": "unknown"}`
- `Actual Held-Out Outcome: yes`
- `Predicted Subscription: yes`
- `Probability (no / yes): 0.2751 / 0.7249`

---

## 5. Summary

- No dependency downgrades or firewall/antivirus changes were needed.
- Explicitly binding `PYSPARK_PYTHON`, `PYSPARK_DRIVER_PYTHON`, `spark.pyspark.python`, and `spark.pyspark.driver.python` to `sys.executable` (alongside `127.0.0.1` driver binding) resolved the Python worker connection timeout.
