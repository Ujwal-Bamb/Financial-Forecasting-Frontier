"""
Spark Structured Streaming Processor for Synthetic Banking Transactions.

Reads JSON event files from data/streaming/incoming/ using an explicit schema,
parses event timestamps, applies watermarking and 5-minute event-time window
aggregations, and evaluates a synthetic high-value threshold alert (demo only).
"""

from __future__ import annotations

import argparse
import logging
import os
import sys
from pathlib import Path
from typing import Tuple

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from spark.scripts.spark_utils import configure_spark_env, build_local_spark_session

configure_spark_env()
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
logger = logging.getLogger("streaming_processor")

TRANSACTION_SCHEMA = StructType(
    [
        StructField("transaction_id", StringType(), nullable=False),
        StructField("customer_id", StringType(), nullable=False),
        StructField("transaction_amount", DoubleType(), nullable=False),
        StructField("merchant_category", StringType(), nullable=True),
        StructField("transaction_type", StringType(), nullable=True),
        StructField("transaction_timestamp", StringType(), nullable=False),
        StructField("transaction_status", StringType(), nullable=True),
        StructField("channel", StringType(), nullable=True),
        StructField("city", StringType(), nullable=True),
    ]
)


def build_spark_session(app_name: str = "BankingStructuredStreaming") -> SparkSession:
    """Create a Windows-safe local SparkSession with explicit Python worker config."""
    return build_local_spark_session(
        app_name=app_name,
        master="local[2]",
        extra_configs={"spark.sql.shuffle.partitions": "2"},
    )


def transform_transactions(
    raw_df: DataFrame,
    window_duration: str = "5 minutes",
    watermark_duration: str = "2 minutes",
    alert_threshold: float = 10000.0,
) -> Tuple[DataFrame, DataFrame]:
    """
    Pure transformation logic for event-time window aggregations and synthetic threshold alerts.
    Returns (windowed_aggregations_df, synthetic_alerts_df).
    """
    parsed_df = raw_df.withColumn(
        "event_time", F.to_timestamp(F.col("transaction_timestamp"))
    ).filter(F.col("event_time").isNotNull())

    watermarked_df = parsed_df.withWatermark("event_time", watermark_duration)

    agg_df = (
        watermarked_df.groupBy(
            F.window(F.col("event_time"), window_duration).alias("time_window"),
            F.col("city"),
            F.col("channel"),
        )
        .agg(
            F.count("transaction_id").alias("transaction_count"),
            F.round(F.sum("transaction_amount"), 2).alias("total_amount"),
            F.round(F.avg("transaction_amount"), 2).alias("avg_amount"),
        )
        .select(
            F.col("time_window.start").cast("string").alias("window_start"),
            F.col("time_window.end").cast("string").alias("window_end"),
            "city",
            "channel",
            "transaction_count",
            "total_amount",
            "avg_amount",
        )
    )

    alerts_df = parsed_df.filter(F.col("transaction_amount") >= F.lit(alert_threshold)).select(
        "transaction_id",
        "customer_id",
        "transaction_amount",
        "city",
        "channel",
        "merchant_category",
        F.col("event_time").cast("string").alias("event_time"),
        F.lit("SYNTHETIC_HIGH_VALUE_DEMO_ALERT").alias("alert_type"),
    )
    return agg_df, alerts_df


def _write_batch_csv(batch_df: DataFrame, batch_id: int, out_dir: Path, prefix: str) -> None:
    """Persist micro-batch DataFrame to CSV using Pandas (avoids Windows winutils.exe sink issue)."""
    pdf = batch_df.toPandas()
    if pdf.empty:
        return
    out_dir.mkdir(parents=True, exist_ok=True)
    target = out_dir / f"{prefix}_batch_{batch_id:04d}.csv"
    pdf.to_csv(target, index=False)
    logger.info("Persisted %d rows to %s", len(pdf), target)


def run_streaming(
    input_dir: Path,
    output_dir: Path,
    checkpoint_dir: Path,
    window_duration: str = "5 minutes",
    watermark_duration: str = "2 minutes",
    alert_threshold: float = 10000.0,
    demo_console: bool = True,
    available_now: bool = True,
    timeout_seconds: int = 30,
) -> dict:
    """Execute Spark Structured Streaming queries and shut down gracefully."""
    if not input_dir.exists():
        raise FileNotFoundError(f"Streaming input directory does not exist: {input_dir}")

    agg_out = output_dir / "aggregations"
    alert_out = output_dir / "alerts"
    agg_ckpt = checkpoint_dir / "aggregations"
    alert_ckpt = checkpoint_dir / "alerts"
    agg_ckpt.mkdir(parents=True, exist_ok=True)
    alert_ckpt.mkdir(parents=True, exist_ok=True)

    spark = build_spark_session()
    spark.sparkContext.setLogLevel("WARN")
    queries = []

    try:
        raw_stream = (
            spark.readStream.schema(TRANSACTION_SCHEMA)
            .option("maxFilesPerTrigger", 2)
            .json(str(input_dir))
        )

        agg_df, alerts_df = transform_transactions(
            raw_stream,
            window_duration=window_duration,
            watermark_duration=watermark_duration,
            alert_threshold=alert_threshold,
        )

        agg_writer = (
            agg_df.writeStream.queryName("banking_window_aggregations")
            .outputMode("update")
            .option("checkpointLocation", str(agg_ckpt))
            .foreachBatch(lambda df, bid: _write_batch_csv(df, bid, agg_out, "aggregations"))
        )
        alert_writer = (
            alerts_df.writeStream.queryName("banking_synthetic_alerts")
            .outputMode("append")
            .option("checkpointLocation", str(alert_ckpt))
            .foreachBatch(lambda df, bid: _write_batch_csv(df, bid, alert_out, "alerts"))
        )

        if available_now:
            agg_writer = agg_writer.trigger(availableNow=True)
            alert_writer = alert_writer.trigger(availableNow=True)
        else:
            agg_writer = agg_writer.trigger(processingTime="2 seconds")
            alert_writer = alert_writer.trigger(processingTime="2 seconds")

        q_agg = agg_writer.start()
        q_alert = alert_writer.start()
        queries = [q_agg, q_alert]

        if demo_console:
            q_console = (
                alerts_df.writeStream.queryName("banking_alerts_console")
                .outputMode("append")
                .format("console")
                .option("truncate", "false")
                .trigger(availableNow=True if available_now else False)
                .start()
            )
            queries.append(q_console)

        for q in queries:
            if available_now:
                q.awaitTermination()
            else:
                q.awaitTermination(timeout_seconds)

        status_summary = {
            q.name: {
                "isActive": q.isActive,
                "lastProgress": q.lastProgress.get("numInputRows") if q.lastProgress else 0,
            }
            for q in queries
        }
        logger.info("Streaming execution completed. Query summary: %s", status_summary)
        return status_summary
    finally:
        for q in queries:
            if q.isActive:
                q.stop()
        spark.stop()


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Spark Structured Streaming processor for synthetic transactions.")
    parser.add_argument("--input-dir", type=str, default="data/streaming/incoming")
    parser.add_argument("--output-dir", type=str, default="streaming/outputs")
    parser.add_argument("--checkpoint-dir", type=str, default="data/streaming/checkpoints")
    parser.add_argument("--window", type=str, default="5 minutes")
    parser.add_argument("--watermark", type=str, default="2 minutes")
    parser.add_argument("--alert-threshold", type=float, default=10000.0)
    parser.add_argument("--no-console", action="store_true")
    parser.add_argument("--timeout", type=int, default=30)
    parser.add_argument("--continuous", action="store_true", help="Run micro-batches until --timeout instead of availableNow.")
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    project_root = Path(__file__).resolve().parents[2]
    in_dir = Path(args.input_dir) if Path(args.input_dir).is_absolute() else project_root / args.input_dir
    out_dir = Path(args.output_dir) if Path(args.output_dir).is_absolute() else project_root / args.output_dir
    ckpt_dir = Path(args.checkpoint_dir) if Path(args.checkpoint_dir).is_absolute() else project_root / args.checkpoint_dir

    run_streaming(
        input_dir=in_dir,
        output_dir=out_dir,
        checkpoint_dir=ckpt_dir,
        window_duration=args.window,
        watermark_duration=args.watermark,
        alert_threshold=args.alert_threshold,
        demo_console=not args.no_console,
        available_now=not args.continuous,
        timeout_seconds=args.timeout,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
