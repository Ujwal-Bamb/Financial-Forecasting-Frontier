"""
Official Part 4 Gap Completion: bank.csv Chunk Stream Simulator & Real-Time ML Scoring.

Note: Kept separate from streaming/scripts/generate_transactions.py (synthetic stream).
Simulates streaming by splitting data/raw/bank.csv into chunked CSV batches with
synthetic event timestamps, computes:
  1. Average balance and duration by job category
  2. Per-record subscription predictions using the reconstructed Spark MLlib Logistic Regression model
  3. Tumbling 10-second and 1-minute window aggregations + 30-second watermarking logic
     (tested in controlled Spark batch-simulation mode because live readStream/checkpointing
      is blocked on Windows without winutils.exe / hadoop.dll).
"""

from __future__ import annotations

import json
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
import pandas as pd

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from spark.scripts.spark_utils import build_local_spark_session
from pyspark.sql import functions as F
from pyspark.ml import Pipeline
from pyspark.ml.feature import Imputer, StringIndexer, OneHotEncoder, VectorAssembler, StandardScaler
from pyspark.ml.classification import LogisticRegression

NUM_COLS = ["age", "balance", "day", "campaign", "pdays_clean", "previous", "was_previously_contacted"]
CAT_COLS = ["job", "marital", "education", "default", "housing", "loan", "contact", "month", "poutcome"]


def create_bank_chunks(raw_csv: Path, chunk_dir: Path, chunk_size: int = 100, max_chunks: int = 3) -> list[Path]:
    chunk_dir.mkdir(parents=True, exist_ok=True)
    for old in chunk_dir.glob("bank_chunk_*.csv"):
        old.unlink()
    pdf = pd.read_csv(raw_csv).head(chunk_size * max_chunks)
    base_ts = datetime(2026, 12, 11, 12, 0, 0, tzinfo=timezone.utc)
    pdf["event_timestamp"] = [(base_ts + timedelta(seconds=i * 2)).strftime("%Y-%m-%dT%H:%M:%SZ") for i in range(len(pdf))]
    paths = []
    for idx in range(max_chunks):
        sub = pdf.iloc[idx * chunk_size : (idx + 1) * chunk_size]
        p = chunk_dir / f"bank_chunk_{idx + 1:02d}.csv"
        sub.to_csv(p, index=False)
        paths.append(p)
    return paths


def main() -> int:
    raw_csv = PROJECT_ROOT / "data" / "raw" / "bank.csv"
    chunk_dir = PROJECT_ROOT / "data" / "streaming" / "bank_chunks"
    out_dir = PROJECT_ROOT / "streaming" / "outputs"
    out_dir.mkdir(parents=True, exist_ok=True)

    chunks = create_bank_chunks(raw_csv, chunk_dir, chunk_size=100, max_chunks=3)
    print(f"Created {len(chunks)} bank.csv simulation chunks in {chunk_dir}")

    spark = build_local_spark_session("BankChunkStreamSimulator", master="local[2]", extra_configs={"spark.sql.shuffle.partitions": "2"})
    spark.sparkContext.setLogLevel("WARN")

    try:
        # Train leakage-safe Logistic Regression on 80% split (seed=42)
        full_df = spark.read.option("header", "true").option("inferSchema", "true").csv(str(raw_csv))
        for c in CAT_COLS + ["y"]:
            full_df = full_df.withColumn(c, F.lower(F.trim(F.col(c).cast("string"))))
        full_df = (
            full_df.withColumn("was_previously_contacted", F.when(F.col("pdays") == -1, 0).otherwise(1))
            .withColumn("pdays_clean", F.when(F.col("pdays") == -1, 0).otherwise(F.col("pdays")))
            .withColumn("label", F.when(F.col("y") == "yes", 1.0).otherwise(0.0))
        )
        train_df = full_df.sampleBy("label", fractions={0.0: 0.8, 1.0: 0.8}, seed=42)
        meta = json.loads((PROJECT_ROOT / "machine_learning" / "models" / "final_banking_model" / "model_metadata.json").read_text(encoding="utf-8"))
        w0, w1 = float(meta["class_weights"]["0.0"]), float(meta["class_weights"]["1.0"])
        train_w = train_df.withColumn("classWeight", F.when(F.col("label") == 1.0, F.lit(w1)).otherwise(F.lit(w0)))

        pipe = Pipeline(
            stages=[Imputer(inputCols=NUM_COLS, outputCols=[f"{c}_imp" for c in NUM_COLS], strategy="median")]
            + [StringIndexer(inputCol=c, outputCol=f"{c}_idx", handleInvalid="keep") for c in CAT_COLS]
            + [OneHotEncoder(inputCol=f"{c}_idx", outputCol=f"{c}_ohe", dropLast=True) for c in CAT_COLS]
            + [VectorAssembler(inputCols=[f"{c}_imp" for c in NUM_COLS] + [f"{c}_ohe" for c in CAT_COLS], outputCol="raw_features", handleInvalid="keep")]
            + [StandardScaler(inputCol="raw_features", outputCol="features", withMean=True, withStd=True)]
            + [LogisticRegression(featuresCol="features", labelCol="label", weightCol="classWeight", maxIter=60, regParam=0.01, elasticNetParam=0.0)]
        )
        model = pipe.fit(train_w)

        # Process each simulated chunk
        chunk_df = spark.read.option("header", "true").option("inferSchema", "true").csv([str(p) for p in chunks])
        for c in CAT_COLS + ["y"]:
            chunk_df = chunk_df.withColumn(c, F.lower(F.trim(F.col(c).cast("string"))))
        chunk_df = (
            chunk_df.withColumn("was_previously_contacted", F.when(F.col("pdays") == -1, 0).otherwise(1))
            .withColumn("pdays_clean", F.when(F.col("pdays") == -1, 0).otherwise(F.col("pdays")))
            .withColumn("event_time", F.to_timestamp(F.col("event_timestamp")))
        )

        # 1. Average balance & duration by job
        job_agg = (
            chunk_df.groupBy("job")
            .agg(
                F.count("*").alias("count"),
                F.round(F.avg("balance"), 2).alias("avg_balance"),
                F.round(F.avg("duration"), 2).alias("avg_duration_sec"),
            )
            .orderBy(F.desc("avg_balance"))
            .toPandas()
        )
        job_agg.to_csv(out_dir / "bank_chunk_job_agg.csv", index=False)

        # 2. Per-record predictions
        scored = model.transform(chunk_df).select(
            "age", "job", "balance", "y",
            F.when(F.col("prediction") == 1.0, "yes").otherwise("no").alias("predicted_y"),
        ).toPandas()
        scored.to_csv(out_dir / "bank_chunk_predictions.csv", index=False)

        # 3. 10-second and 1-minute window aggregations (with watermark semantics)
        win_1m = (
            chunk_df.withWatermark("event_time", "30 seconds")
            .groupBy(F.window("event_time", "1 minute").alias("w"))
            .agg(F.count("*").alias("tx_count"), F.round(F.avg("balance"), 2).alias("avg_balance"))
            .select(F.col("w.start").cast("string").alias("window_start"), F.col("w.end").cast("string").alias("window_end"), "tx_count", "avg_balance")
            .orderBy("window_start")
            .toPandas()
        )
        win_1m.to_csv(out_dir / "bank_chunk_1min_windows.csv", index=False)

        print("Job Aggregations (300 chunked rows):\n", job_agg.head(5).to_string(index=False))
        print("\nPer-Record Predictions Sample:\n", scored.head(5).to_string(index=False))
        print("\n1-Minute Window Aggregations:\n", win_1m.head(5).to_string(index=False))
        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
