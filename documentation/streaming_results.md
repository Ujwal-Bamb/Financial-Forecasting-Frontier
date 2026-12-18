# Spark Structured Streaming Results and Verification Report

**Scripts:** `streaming/scripts/bank_chunk_stream_simulator.py`, `streaming/scripts/streaming_processor.py`, `streaming/scripts/test_streaming.py`
**Notebook:** `streaming/notebooks/Real_Time_Transaction_Analysis.ipynb` (`12` cells, `6` code cells, `0` errors)
**Important Note:** Source records come from sequential chunks of `data/raw/bank.csv` (`3` chunks × `100` rows = `300` rows). Because `bank.csv` has no original transaction timestamps, `event_timestamp` is **simulated** (`2`-second intervals starting `2026-12-11T12:00:00Z`). Predictions are **term-deposit subscription predictions (`yes` / `no`)**, not fraud detection.

## 1. Environment and Configuration

- **Windows Host:** Windows 11 (64-bit), Apache Spark `4.3.0` (`local[2]`), Python `3.13.8` (`.venv`)
- **Linux Docker Runtime:** `banking-spark:4.3.0-python3.11` (Spark `4.3.0`, Python `3.11.18`, Java `21.0.13`)
- **Input Chunks:** `data/streaming/bank_chunks/bank_chunk_01..03.csv` (`300` records total)
- **Window Durations:** `10 seconds` and `1 minute` tumbling event-time windows
- **Watermark Duration:** `30 seconds`
- **Statistical Anomaly Rule:** `balance >= 10,000.0` (demonstration threshold only)
- **Persisted ML Model:** `machine_learning/models/final_banking_model/spark_pipeline_model` (`22` stages, Tuned Logistic Regression, `duration` excluded)

## 2. Windows Micro-Batch Simulation Results (`test_streaming.py`)

- **Chunk Generation & Schema Validation:** `[PASS]` Created `3` CSV chunks (`300` rows) matching `BANK_CHUNK_SCHEMA` (`18` fields).
- **Job Aggregations (`bank_chunk_job_agg.csv`):** `[PASS]` Aggregated `12` job categories with record counts, average balance, and average contact duration.
- **10-Second Windows (`bank_chunk_10sec_windows.csv`):** `[PASS]` Produced `60` tumbling windows (`5` rows each, total = `300`).
- **1-Minute Windows (`bank_chunk_1min_windows.csv`):** `[PASS]` Produced `10` tumbling windows (total = `300`).
- **High-Balance Anomalies (`bank_chunk_anomalies.csv`):** `[PASS]` Flagged `6` records with `balance >= 10,000.0`.
- **ML Feature Preparation & Rejection Check:** `[PASS]` Verified `300` valid / `0` rejected on clean chunks and `0` valid / `1` rejected (`missing_or_invalid_required_feature`) on a synthetic null-`age` record.
- **Native Windows `readStream` Attempt:** `[BLOCKED]` Failed with `Py4JJavaError` (`NativeIO$Windows.access0` / missing `winutils.exe`).

## 3. Linux Docker Structured Streaming and ML Scoring (`docker_streaming_ml.log`)

Executed `streaming_processor.py` in `banking-spark:4.3.0-python3.11` (`DOCKER_STREAMING_EXIT=0`) with `trigger(availableNow=True)` across four independent queries and checkpoints:

| Query Name | Checkpoint Directory | Output Mode | Verified Result |
| :--- | :--- | :--- | :--- |
| `bank_1m_windows` | `data/streaming/checkpoints/bank_1m` | `update` | Recovered cleanly from offset `2` (`0` rows reprocessed); `state=True` |
| `bank_job_agg` | `data/streaming/checkpoints/bank_job_agg` | `update` | Processed `300` rows across `12` jobs (`technician`: `57`, `avg_balance=1275.32`) |
| `bank_10s_windows` | `data/streaming/checkpoints/bank_10s` | `update` | Emitted `60` 10-second windows (`5` rows per window) |
| `bank_predictions` | `data/streaming/checkpoints/bank_predictions` | `append` | Loaded `22`-stage `PipelineModel`; scored `300` rows (`prob_no + prob_yes = 1.0000`) |

Sample verified predictions from `bank_predictions` (`docker_streaming_ml.log`):

| Age | Job | Balance | `poutcome` | Actual `y` | Predicted `y` | `prob_no` | `prob_yes` |
| ---: | :--- | ---: | :--- | :--- | :--- | ---: | ---: |
| 30 | `unemployed` | 1787.0 | `unknown` | `no` | `yes` | 0.3257 | 0.6743 |
| 33 | `services` | 4789.0 | `failure` | `no` | `no` | 0.6392 | 0.3608 |
| 56 | `unemployed` | 3391.0 | `unknown` | `yes` | `yes` | 0.4918 | 0.5082 |
| 34 | `technician` | 992.0 | `success` | `no` | `yes` | 0.1838 | 0.8162 |

## 4. Controlled Late-Event Watermark Demonstration (`docker_late_event_demo.log`)

Executed in `banking-spark:4.3.0-python3.11` (`LATE_DEMO_EXIT=0`) using simulated timestamps and `.withWatermark("event_time", "30 seconds")`:

- **Trigger 1:** Ingested events up to `2026-12-11T12:01:00Z`, advancing the watermark to `2026-12-11T12:00:30Z`.
- **Trigger 2:** Ingested one on-time event (`12:00:45Z >= 12:00:30Z`) and one late event (`12:00:15Z < 12:00:30Z`).
- **Observed Output:** Window `[2026-12-11 12:00:30, 2026-12-11 12:01:00)` emitted `event_count = 1`, `avg_balance = 4000.0`, and Spark state metrics recorded `numRowsDroppedByWatermark = 1`.
