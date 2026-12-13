# Environment Audit Report

**Project:** Financial Forecasting Frontier: Distributed ML  
**Audit Date:** 2026-12-11  
**Project Directory:** `C:\Almabetter\Projects\Financial Forecasting Frontier`

---

## 1. Installed Components

| Component | Status | Version / Details | Location / Notes |
| :--- | :--- | :--- | :--- |
| **Operating System** | Installed | Microsoft Windows 11 Home Single Language (Build `10.0.26300`, 64-bit) | Host OS |
| **Python** | Installed | `Python 3.13.8` (64-bit) | `C:\Users\ujwal\AppData\Local\Programs\Python\Python313\python.exe` |
| **pip** | Installed | `pip 26.2.1` | Bound to Python 3.13 |
| **Java / JDK** | Installed | `openjdk version "21.0.13.1" 2026-11-17 LTS` (Eclipse Adoptium Temurin) | `JAVA_HOME=C:\Program Files\Eclipse Adoptium\jdk-21.0.13.10002-hotspot\` |
| **Git** | Installed | `git version 2.56.1.windows.1` | System PATH |
| **Docker Desktop** | Installed & Running | Client `29.1.2`, Docker Compose `v2.40.3-desktop.1` | `C:\Program Files\Docker\Docker\resources\bin\docker.exe` |
| **WSL2** | Installed & Running | Default Distribution: `docker-desktop` (WSL Version 2) | Used by Docker Desktop |

---

## 2. Missing Components (Native Host)

| Component | Status | Notes |
| :--- | :--- | :--- |
| **Hadoop / HDFS** | Missing on Windows host | `HADOOP_HOME` is unset; `where.exe hadoop` returned no results. |
| **Apache Hive** | Missing on Windows host | `HIVE_HOME` is unset; `where.exe hive` returned no results. |
| **Apache Spark** | Missing on Windows host | `SPARK_HOME` is unset; `where.exe spark-submit` returned no results. |
| **PySpark** | Missing in project | Will be installed in project `.venv`. |
| **Jupyter Notebook** | Missing in global PATH | Will be installed in project `.venv`. |
| **Data Science Python Libs** | Missing in project | `pandas`, `numpy`, `matplotlib`, `seaborn`, `scikit-learn`, `pyarrow` will be installed in `.venv`. |

---

## 3. Compatibility Analysis & Architectural Decisions

1. **Java 21 vs. Native Hadoop/Hive/Spark on Windows:**
   - The host has **Java 21 LTS** (`21.0.13.1`), which is compatible with **Apache Spark 3.5+ / 4.0+** (when configured cleanly) and **PySpark**.
   - Native Apache Hadoop 3.x and Apache Hive 3.x/4.x on Windows require `winutils.exe`, `hadoop.dll`, POSIX-style permission workarounds, and typically expect Java 8 or Java 11. Running native Hadoop/Hive daemons directly on Windows 11 is fragile and error-prone.
2. **Python 3.13.8 vs. PySpark:**
   - Python 3.13 removed legacy `distutils` and `socketserver` behaviors that older PySpark versions (< 3.5.3) depended on. Using **PySpark >= 3.5.3** (or 4.x) resolves compatibility with Python 3.13.
3. **Recommended Infrastructure Strategy for Hadoop & Hive:**
   - **Docker Desktop (WSL2 backend) is already installed and running** on this machine.
   - Instead of fragile native Windows Hadoop/Hive binaries or modifying system `JAVA_HOME`, we can run **Apache Hadoop HDFS (NameNode + DataNode)** and **Apache Hive (HiveServer2 + Metastore)** inside isolated, reproducible Docker containers via `docker compose`, while running **PySpark** and **Jupyter** natively inside the project's `.venv` on Windows.
   - Existing running containers (`voyage-api`, `k8s_voyage-analytics-api...`) will not be touched.

---

## 4. Required Installation Steps & Permissions

1. **No Administrator privileges required** for:
   - Creating `.venv` and installing Python packages (`pyspark`, `pandas`, `numpy`, `matplotlib`, `seaborn`, `scikit-learn`, `pyarrow`, `jupyter`, `notebook`).
   - Running Docker Compose containers for Hadoop HDFS and Hive (Docker Desktop is already running).
2. **Host Environment Variables:**
   - Existing `JAVA_HOME` and system `PATH` will **not** be overwritten.
   - Project-local `.venv` will isolate all Python dependencies.
