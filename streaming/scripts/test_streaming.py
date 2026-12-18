
"""
Streaming Verification Suite for bank.csv Chunk Simulation & Structured Streaming.

Verifies:
1. Generation of three bank.csv chunks (300 records).
2. Explicit schema loading and Spark transformations.
3. ML feature validation and rejection reasons.
4. Missing columns, invalid categories and numeric boundaries.
5. Persisted MLlib model loading and prediction probabilities.
6. Isolated live Structured Streaming execution.

Windows NativeIO compatibility failures are reported as BLOCKED.
Unexpected failures cause a nonzero exit code.

Existing verified checkpoints are never deleted or overwritten.
"""

from __future__ import annotations

import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]

if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from pyspark.sql import functions as F

from streaming.scripts.bank_chunk_stream_simulator import create_bank_chunks

from streaming.scripts.streaming_processor import (
    BANK_CHUNK_SCHEMA,
    build_spark_session,
    load_persisted_pipeline_model,
    prepare_ml_streaming_features,
    score_bank_stream,
    run_live_structured_streaming,
    transform_bank_stream,
)


def check(condition: bool, message: str) -> None:
    """Raise an assertion error when a verification fails."""

    if not condition:
        raise AssertionError(message)


def is_windows_nativeio_blocker(exc: Exception) -> bool:
    """Identify the known Windows Hadoop NativeIO compatibility blocker."""

    message = f"{type(exc).__name__}: {exc}".lower()

    known_patterns = [
        "nativeio$windows",
        "nativeio",
        "winutils.exe",
        "hadoop.dll",
        "could not locate executable null",
    ]

    return any(pattern in message for pattern in known_patterns)


def main() -> int:
    raw_csv = PROJECT_ROOT / "data" / "raw" / "bank.csv"

    chunk_dir = (
        PROJECT_ROOT
        / "data"
        / "streaming"
        / "bank_chunks"
    )

    out_dir = (
        PROJECT_ROOT
        / "streaming"
        / "outputs"
    )

    # Separate test checkpoints. Never reuse or modify the
    # previously verified production/demo checkpoint directories.
    test_ckpt_dir = (
        PROJECT_ROOT
        / "data"
        / "streaming"
        / "checkpoints_processor_test"
    )

    out_dir.mkdir(parents=True, exist_ok=True)

    check(raw_csv.exists(), f"Dataset not found: {raw_csv}")

    print("\n========== 1. CHUNK GENERATION ==========")

    chunks = create_bank_chunks(
        raw_csv,
        chunk_dir,
        chunk_size=100,
        max_chunks=3,
    )

    check(len(chunks) == 3, f"Expected 3 chunks, got {len(chunks)}")

    print(f"[PASS] Created {len(chunks)} chunks.")

    spark = build_spark_session("TestBankChunkStreaming")

    spark.sparkContext.setLogLevel("WARN")

    try:
        print("\n========== 2. DATA LOADING AND TRANSFORMATIONS ==========")

        df = (
            spark.read
            .schema(BANK_CHUNK_SCHEMA)
            .option("header", "true")
            .csv([str(path) for path in chunks])
        )

        total_rows = df.count()

        check(
            total_rows == 300,
            f"Expected 300 rows, received {total_rows}",
        )

        print(f"[PASS] Loaded {total_rows} records.")

        (
            job_agg_df,
            win_10s_df,
            win_1m_df,
            anomalies_df,
        ) = transform_bank_stream(df)

        job_pdf = (
            job_agg_df
            .orderBy("avg_balance", ascending=False)
            .toPandas()
        )

        w10_pdf = (
            win_10s_df
            .orderBy("window_start")
            .toPandas()
        )

        w1m_pdf = (
            win_1m_df
            .orderBy("window_start")
            .toPandas()
        )

        anom_pdf = (
            anomalies_df
            .orderBy("balance", ascending=False)
            .toPandas()
        )

        check(len(job_pdf) > 0, "Job aggregation returned no rows.")
        check(len(w10_pdf) > 0, "10-second windows returned no rows.")
        check(len(w1m_pdf) > 0, "1-minute windows returned no rows.")

        check(
            int(w10_pdf["tx_count"].sum()) == 300,
            "10-second window record count does not equal 300.",
        )

        check(
            int(w1m_pdf["tx_count"].sum()) == 300,
            "1-minute window record count does not equal 300.",
        )

        w10_pdf.to_csv(
            out_dir / "bank_chunk_10sec_windows.csv",
            index=False,
        )

        w1m_pdf.to_csv(
            out_dir / "bank_chunk_1min_windows.csv",
            index=False,
        )

        anom_pdf.to_csv(
            out_dir / "bank_chunk_anomalies.csv",
            index=False,
        )

        print(f"[PASS] Job aggregation: {len(job_pdf)} jobs.")
        print(f"[PASS] 10-second windows: {len(w10_pdf)}.")
        print(f"[PASS] 1-minute windows: {len(w1m_pdf)}.")
        print(f"[PASS] Window totals: 300 records each.")
        print(f"[PASS] High-balance records: {len(anom_pdf)}.")

        print("\n========== 3. ML FEATURE VALIDATION ==========")

        valid_df, rejected_df = prepare_ml_streaming_features(df)

        valid_count = valid_df.count()
        rejected_count = rejected_df.count()

        check(
            valid_count == 300 and rejected_count == 0,
            (
                "Clean data validation failed: "
                f"valid={valid_count}, rejected={rejected_count}"
            ),
        )

        print("[PASS] All 300 clean records accepted.")

        # Null-age rejection.
        bad_df = spark.createDataFrame(
            [
                (
                    None,
                    "admin.",
                    "married",
                    "tertiary",
                    "no",
                    100.0,
                    "no",
                    "no",
                    "cellular",
                    5,
                    "may",
                    120.0,
                    1,
                    -1,
                    0,
                    "unknown",
                    "no",
                    "2026-12-11T12:00:00Z",
                )
            ],
            schema=BANK_CHUNK_SCHEMA,
        )

        bad_valid, bad_rejected = prepare_ml_streaming_features(bad_df)

        check(
            bad_valid.count() == 0 and bad_rejected.count() == 1,
            "Null-age record was not rejected correctly.",
        )

        check(
            "age" in bad_rejected.first()["rejection_reason"],
            "Null-age rejection reason does not identify age.",
        )

        print("[PASS] Null-age record rejected with a specific reason.")

        # Invalid category rejection.
        invalid_category_df = df.withColumn(
            "job",
            F.lit("invalid_job"),
        )

        cat_valid, cat_rejected = prepare_ml_streaming_features(
            invalid_category_df
        )

        check(
            cat_valid.count() == 0,
            "Invalid job category was incorrectly accepted.",
        )

        check(
            cat_rejected.count() == 300,
            "Invalid job category rejection count is incorrect.",
        )

        check(
            "job" in cat_rejected.first()["rejection_reason"],
            "Invalid-category rejection reason does not identify job.",
        )

        print("[PASS] Invalid category rejected.")

        # Numeric boundary rejection.
        invalid_numeric_df = df.withColumn(
            "age",
            F.lit(1000),
        )

        num_valid, num_rejected = prepare_ml_streaming_features(
            invalid_numeric_df
        )

        check(
            num_valid.count() == 0 and num_rejected.count() == 300,
            "Out-of-range age values were not rejected.",
        )

        check(
            "age" in num_rejected.first()["rejection_reason"],
            "Numeric rejection reason does not identify age.",
        )

        print("[PASS] Out-of-range age values rejected.")

        # Missing required column validation.
        missing_column_df = df.drop("job")

        missing_column_rejected = False

        try:
            prepare_ml_streaming_features(missing_column_df)

        except ValueError as exc:
            missing_column_rejected = True

            check(
                "job" in str(exc),
                "Missing-column error does not identify job.",
            )

        check(
            missing_column_rejected,
            "Missing required column did not raise ValueError.",
        )

        print("[PASS] Missing required column detected.")

        # pdays=-1 must remain valid.
        sentinel_df = bad_df.withColumn("age", F.lit(35))

        sentinel_valid, sentinel_rejected = prepare_ml_streaming_features(
            sentinel_df
        )

        check(
            sentinel_valid.count() == 1
            and sentinel_rejected.count() == 0,
            "Valid pdays=-1 sentinel was incorrectly rejected.",
        )

        sentinel_row = sentinel_valid.first()

        check(
            sentinel_row["pdays_clean"] == 0
            and sentinel_row["was_previously_contacted"] == 0,
            "pdays sentinel transformation is incorrect.",
        )

        print("[PASS] pdays=-1 sentinel transformation verified.")

        print("\n========== 4. PERSISTED MODEL PREDICTION ==========")

        model = load_persisted_pipeline_model()

        check(
            len(model.stages) == 22,
            (
                "Unexpected persisted model stage count: "
                f"{len(model.stages)}"
            ),
        )

        predictions_df, prediction_rejections = score_bank_stream(
            df,
            model,
        )

        prediction_count = predictions_df.count()

        check(
            prediction_count == 300,
            f"Expected 300 predictions, received {prediction_count}.",
        )

        check(
            prediction_rejections.count() == 0,
            "Clean prediction input produced rejected records.",
        )

        required_prediction_columns = {
            "prediction_class",
            "predicted_y",
            "prob_no",
            "prob_yes",
        }

        missing_prediction_columns = (
            required_prediction_columns
            .difference(predictions_df.columns)
        )

        check(
            not missing_prediction_columns,
            (
                "Missing prediction columns: "
                f"{sorted(missing_prediction_columns)}"
            ),
        )

        invalid_probabilities = predictions_df.filter(
            F.col("prob_no").isNull()
            | F.col("prob_yes").isNull()
            | (F.col("prob_no") < 0)
            | (F.col("prob_no") > 1)
            | (F.col("prob_yes") < 0)
            | (F.col("prob_yes") > 1)
            | (
                F.abs(
                    F.col("prob_no") + F.col("prob_yes") - 1
                ) > 0.001
            )
        ).count()

        check(
            invalid_probabilities == 0,
            "Invalid prediction probabilities detected.",
        )

        check(
            "duration" not in predictions_df.columns,
            "duration must not be included in prediction output.",
        )

        print(f"[PASS] Persisted model loaded: {len(model.stages)} stages.")
        print(f"[PASS] Generated {prediction_count} predictions.")
        print("[PASS] Prediction probability checks passed.")
        print("[PASS] duration excluded from model prediction output.")

        predictions_df.limit(10).toPandas().to_csv(
            out_dir / "bank_chunk_prediction_sample.csv",
            index=False,
        )

    except Exception as exc:
        print(
            f"\n[FAIL] Spark verification failed: "
            f"{type(exc).__name__}: {exc}"
        )

        return 1

    finally:
        spark.stop()

    print("\n========== 5. LIVE STRUCTURED STREAMING ==========")

    # This is deliberately a separate checkpoint location.
    # It does not reuse or overwrite the existing verified checkpoints.
    test_ckpt_dir.mkdir(parents=True, exist_ok=True)

    try:
        progress = run_live_structured_streaming(
            input_dir=chunk_dir,
            checkpoint_dir=test_ckpt_dir,
        )

        check(
            "bank_1m_windows" in progress,
            "One-minute streaming query did not complete.",
        )

        print("[PASS] Live Structured Streaming completed.")

        for query_name, query_progress in progress.items():
            print(
                f"[PASS] {query_name}: "
                f"{query_progress.get('numInputRows', 'N/A')} input rows."
            )

    except Exception as exc:

        if is_windows_nativeio_blocker(exc):
            print(
                "[BLOCKED] Windows Hadoop NativeIO compatibility issue: "
                f"{type(exc).__name__}: "
                f"{str(exc).splitlines()[0]}"
            )

            print(
                "[INFO] Linux Docker streaming execution remains "
                "the authoritative live-streaming verification."
            )

        else:
            print(
                f"[FAIL] Unexpected streaming error: "
                f"{type(exc).__name__}: {exc}"
            )

            return 1

    print("\n========== STREAMING VERIFICATION SUMMARY ==========")
    print("[PASS] Chunk generation")
    print("[PASS] Spark transformations")
    print("[PASS] ML feature validation")
    print("[PASS] Invalid-record rejection")
    print("[PASS] Dataset boundary validation")
    print("[PASS] Persisted model scoring")
    print("[PASS] Prediction probability validation")
    print("[INFO] Live streaming status reported separately above.")

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
