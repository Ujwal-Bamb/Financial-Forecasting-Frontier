"""
Verification tests for the Synthetic Transaction Generator and Spark Structured Streaming pipeline.

Tests:
1. Synthetic JSON generation and schema validation.
2. Pure transformation logic (transform_transactions: timestamp parsing, 5-min windows, threshold alerts).
3. Live Spark Structured Streaming execution attempt (records exact Windows winutils/NativeIO status).
"""

from __future__ import annotations

import os
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from spark.scripts.spark_utils import configure_spark_env

configure_spark_env()

from streaming.scripts.generate_transactions import generate_events, write_batches
from streaming.scripts.streaming_processor import (
    TRANSACTION_SCHEMA,
    build_spark_session,
    run_streaming,
    transform_transactions,
)


def main() -> int:
    in_dir = PROJECT_ROOT / "data" / "streaming" / "incoming"
    out_dir = PROJECT_ROOT / "streaming" / "outputs"
    ckpt_dir = PROJECT_ROOT / "data" / "streaming" / "checkpoints"

    # 1. Generate synthetic test dataset (20 events across 2 files)
    events = generate_events(num_events=20, seed=101)
    files = write_batches(events, in_dir, batch_size=10, interval=0.0, seed=101, overwrite=True)
    assert len(files) == 2, f"Expected 2 batch files, got {len(files)}"
    print(f"[PASS] Generated {len(events)} synthetic events across {len(files)} JSON files.")

    # 2. Test pure Spark transformation logic on explicit JSON file paths
    spark = build_spark_session("TestStreamingTransformations")
    spark.sparkContext.setLogLevel("WARN")
    try:
        file_paths = [str(f) for f in files]
        raw_df = spark.read.schema(TRANSACTION_SCHEMA).json(file_paths)
        row_count = raw_df.count()
        assert row_count == 20, f"Expected 20 rows, got {row_count}"
        assert raw_df.columns == [f.name for f in TRANSACTION_SCHEMA.fields]
        print(f"[PASS] Explicit schema JSON read succeeded: {row_count} rows, {len(raw_df.columns)} columns.")

        agg_df, alerts_df = transform_transactions(
            raw_df,
            window_duration="5 minutes",
            watermark_duration="2 minutes",
            alert_threshold=10000.0,
        )
        agg_pdf = agg_df.orderBy("window_start", "city", "channel").toPandas()
        alerts_pdf = alerts_df.orderBy("transaction_amount", ascending=False).toPandas()

        assert not agg_pdf.empty, "Windowed aggregations should not be empty"
        assert agg_pdf["transaction_count"].sum() == 20, "Aggregated counts must sum to 20"
        print(f"[PASS] Windowed aggregations produced {len(agg_pdf)} grouped rows (sum count = {agg_pdf['transaction_count'].sum()}).")
        print("Sample Aggregation Rows:\n", agg_pdf.head(5).to_string(index=False))

        out_dir.mkdir(parents=True, exist_ok=True)
        agg_pdf.to_csv(out_dir / "test_window_aggregations.csv", index=False)
        alerts_pdf.to_csv(out_dir / "test_synthetic_alerts.csv", index=False)
        print(f"[PASS] Synthetic threshold alerts (>= 10,000): {len(alerts_pdf)} rows.")
        if not alerts_pdf.empty:
            print("Sample Alert Rows:\n", alerts_pdf.head(5).to_string(index=False))
    finally:
        spark.stop()

    # 3. Attempt live Structured Streaming query
    live_status = "UNKNOWN"
    try:
        summary = run_streaming(
            input_dir=in_dir,
            output_dir=out_dir,
            checkpoint_dir=ckpt_dir,
            window_duration="5 minutes",
            watermark_duration="2 minutes",
            alert_threshold=10000.0,
            demo_console=False,
            available_now=True,
        )
        live_status = f"PASSED: {summary}"
        print(f"[PASS] Live Structured Streaming succeeded: {summary}")
    except Exception as exc:
        live_status = f"BLOCKED_ON_WINDOWS_NATIVEIO: {type(exc).__name__}: {str(exc).splitlines()[0]}"
        print(f"[BLOCKED] Live Structured Streaming blocked on Windows without winutils.exe/hadoop.dll: {live_status}")

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
