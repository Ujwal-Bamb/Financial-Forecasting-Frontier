# Hadoop HDFS Setup

This directory contains the Docker Compose configuration and PowerShell automation scripts for running **Apache Hadoop 3.3.6 HDFS** (NameNode + DataNode) alongside **Apache Hive 4.0.0** on Windows 11 via Docker Desktop.

## Why Docker Compose on Windows?
Native Hadoop binaries on Windows require `winutils.exe`, `hadoop.dll`, and Java 8/11 compatibility workarounds. Using Docker Compose provides a clean, reproducible Linux-based HDFS cluster without modifying host `JAVA_HOME` (Java 21 LTS) or system environment variables.

## Files
- `configuration/docker-compose.yml` — Defines `namenode`, `datanode`, and `hiveserver2` services.
- `configuration/core-site.xml` — Configures `fs.defaultFS=hdfs://namenode:9000`.
- `configuration/hdfs-site.xml` — Configures replication factor `1` and NameNode/DataNode directories.
- `scripts/start_hadoop.ps1` — Starts the cluster and waits for NameNode safe mode to turn OFF.
- `scripts/upload_bank_data.ps1` — Creates `/banking_project/raw/` in HDFS, uploads `data/raw/bank.csv`, and verifies listing & readability.
- `scripts/stop_hadoop.ps1` — Gracefully stops the cluster.

## Usage (from Project Root)
```powershell
powershell -ExecutionPolicy Bypass -File .\hadoop\scripts\start_hadoop.ps1
powershell -ExecutionPolicy Bypass -File .\hadoop\scripts\upload_bank_data.ps1
powershell -ExecutionPolicy Bypass -File .\hadoop\scripts\stop_hadoop.ps1
```

## Web UIs
- **HDFS NameNode UI:** http://localhost:9870
- **HDFS DataNode UI:** http://localhost:9864
