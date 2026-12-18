# Spark Streaming Module (`bank.csv` Chunk Simulation)

This module simulates real-time banking marketing record ingestion by splitting `data/raw/bank.csv` into sequential CSV chunks (`data/streaming/bank_chunks/bank_chunk_01..03.csv`) with assigned simulated `event_timestamp` values (since `bank.csv` is a static marketing dataset without original transaction timestamps).

## Scripts

- `scripts/bank_chunk_stream_simulator.py` — Generates `bank.csv` chunks, computes average balance and duration by `job`, and outputs Windows batch-simulation CSVs in `streaming/outputs/`.
- `scripts/streaming_processor.py` — Defines `BANK_CHUNK_SCHEMA`, `transform_bank_stream()` (`10-second` and `1-minute` windows, `30-second` `withWatermark`, statistical high-balance anomaly rule `balance >= 10,000`), `prepare_ml_streaming_features()`, `score_bank_stream()` (reusing the persisted `22`-stage `spark_pipeline_model` without retraining), and `run_live_structured_streaming()`.
- `scripts/test_streaming.py` — Verifies chunk generation, schema parsing, `10s`/`1m` windows, anomaly filtering, ML feature preparation / invalid-record rejection, and attempts live `readStream` + `checkpointLocation`.

## Windows vs. Linux Docker Execution

- **Windows Host:** Genuine `spark.readStream.csv(...)` and `checkpointLocation` are blocked natively without `winutils.exe` / `hadoop.dll` (`NativeIO$Windows.access0`).
- **Linux Docker (`banking-spark:4.3.0-python3.11`):** Executed `streaming_processor.py` successfully across four independent checkpoints (`bank_1m`, `bank_job_agg`, `bank_10s`, `bank_predictions`) and verified controlled late-event watermark dropping (`numRowsDroppedByWatermark = 1`).
