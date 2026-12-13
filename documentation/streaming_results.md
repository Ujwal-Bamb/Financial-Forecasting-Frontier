# Spark Structured Streaming Results & Verification Report

**Scripts:** `streaming/scripts/generate_transactions.py`, `streaming/scripts/streaming_processor.py`, `streaming/scripts/test_streaming.py`  
**Important Note:** All transaction events are **100% synthetic** and completely unrelated to `data/raw/bank.csv`. Threshold alerts are **demonstration alerts only**, not validated fraud detection.

---

## 1. Test Environment & Configuration

- **OS:** Windows 11 (64-bit)
- **Spark Version:** `4.3.0` (`local[2]`)
- **Python (`.venv`):** `3.13.8`
- **Test Dataset:** `20` synthetic events (`seed=101`) across `2` JSON files in `data/streaming/incoming/` (followed by `60` demo events `seed=42` across `4` JSON files)
- **Window Duration:** `5 minutes` (tumbling event-time window)
- **Watermark Duration:** `2 minutes`
- **Alert Threshold:** `>= 10,000.0` (`SYNTHETIC_HIGH_VALUE_DEMO_ALERT`)
- **Outputs Saved:** `streaming/outputs/test_window_aggregations.csv`, `streaming/outputs/test_synthetic_alerts.csv`

---

## 2. Verified Transformation Results (`test_streaming.py`)

- **Schema Validation:** `[PASS]` Explicit `StructType` (9 fields) read `20` rows cleanly.
- **Timestamp Parsing & Windowed Aggregations:** `[PASS]` Produced `13` grouped `(window, city, channel)` rows; sum of `transaction_count = 20`.

Sample Aggregation Output:
| window_start | window_end | city | channel | transaction_count | total_amount | avg_amount |
| :--- | :--- | :--- | :--- | ---: | ---: | ---: |
| `2026-12-11 15:30:00` | `2026-12-11 15:35:00` | Bengaluru | branch | 1 | 896.53 | 896.53 |
| `2026-12-11 15:30:00` | `2026-12-11 15:35:00` | Bengaluru | pos_terminal | 1 | 122.85 | 122.85 |
| `2026-12-11 15:30:00` | `2026-12-11 15:35:00` | Bengaluru | web_banking | 2 | 5364.53 | 2682.27 |
| `2026-12-11 15:30:00` | `2026-12-11 15:35:00` | Chennai | pos_terminal | 1 | 3000.54 | 3000.54 |
| `2026-12-11 15:30:00` | `2026-12-11 15:35:00` | Delhi | branch | 1 | 3918.21 | 3918.21 |

- **Synthetic Threshold Alerts (`>= 10,000.0`):** `[PASS]` `2` alerts triggered:
  - `SYNTH-TXN-101-00003` (`SYNTH-CUST-1049`, `39,370.95`, Hyderabad, `pos_terminal`, `travel`)
  - `SYNTH-TXN-101-00011` (`SYNTH-CUST-1118`, `31,070.13`, Mumbai, `atm`, `groceries`)

---

## 3. Live Structured Streaming & Checkpoint Verification Status

- **Status:** **BLOCKED on Windows host** (`BLOCKED_ON_WINDOWS_NATIVEIO: Py4JJavaError`).
- **Exact Errors Observed:**
  1. `spark.readStream.json(...)` failed with `java.lang.UnsatisfiedLinkError: 'boolean org.apache.hadoop.io.nativeio.NativeIO$Windows.access0(java.lang.String, int)'` inside `RawLocalFileSystem.listStatus()`.
  2. `writeStream` checkpointing (`data/streaming/checkpoints/`) failed with `java.io.FileNotFoundException: HADOOP_HOME and hadoop.home.dir are unset` (`Shell.getWinUtilsPath()`).
- **Resolution Path:** Run `streaming/scripts/streaming_processor.py` inside a Linux/Docker environment or configure official Hadoop `winutils.exe` + `hadoop.dll` under `HADOOP_HOME` on Windows.
