"""
Customer Term-Deposit Subscription Prediction Workflow (Spark MLlib).

Loads the saved model configuration from machine_learning/models/final_banking_model/,
validates required customer input columns, applies the Spark MLlib pipeline, and
outputs a yes/no prediction with class probabilities.

Usage:
    python machine_learning/predict_customer.py
    python machine_learning/predict_customer.py --json '{"age": 58, "job": "retired", ...}'
"""

from __future__ import annotations

import argparse
import csv
import json
import os
import sys
import tempfile
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from spark.scripts.spark_utils import configure_spark_env, build_local_spark_session

configure_spark_env()
import pandas as pd
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.feature import Imputer, StringIndexer, OneHotEncoder, VectorAssembler, StandardScaler
from pyspark.ml.classification import LogisticRegression

REQUIRED_INPUT_COLS = [
    "age", "job", "marital", "education", "default", "balance",
    "housing", "loan", "contact", "day", "month", "campaign",
    "pdays", "previous", "poutcome",
]

NUM_COLS = ["age", "balance", "day", "campaign", "pdays_clean", "previous", "was_previously_contacted"]
CAT_COLS = ["job", "marital", "education", "default", "housing", "loan", "contact", "month", "poutcome"]


def build_spark_session() -> SparkSession:
    return build_local_spark_session(
        "BankingCustomerPrediction",
        master="local[*]",
        extra_configs={"spark.sql.shuffle.partitions": "2"},
    )


def load_cleaned_spark_df(spark: SparkSession, project_root: Path):
    """Load and prepare cleaned data in pure JVM Spark (avoids Windows Python-worker path-with-spaces issue)."""
    raw_csv = project_root / "data" / "raw" / "bank.csv"
    df = spark.read.option("header", "true").option("inferSchema", "true").csv(str(raw_csv))
    for c in ["job", "marital", "education", "default", "housing", "loan", "contact", "month", "poutcome", "y"]:
        df = df.withColumn(c, F.lower(F.trim(F.col(c).cast("string"))))
    df = (
        df.drop("duration")
        .withColumn("was_previously_contacted", F.when(F.col("pdays") == -1, 0).otherwise(1))
        .withColumn("pdays_clean", F.when(F.col("pdays") == -1, 0).otherwise(F.col("pdays")))
        .withColumn("label", F.when(F.col("y") == "yes", 1.0).otherwise(0.0))
        .withColumn("row_id", F.monotonically_increasing_id())
    )
    return df


def load_or_reconstruct_model(spark: SparkSession, project_root: Path) -> PipelineModel:
    model_dir = project_root / "machine_learning" / "models" / "final_banking_model"
    spark_model_path = model_dir / "spark_pipeline_model"
    metadata = json.loads((model_dir / "model_metadata.json").read_text(encoding="utf-8"))

    if spark_model_path.exists() and metadata.get("spark_save_status") == "SAVED_SPARK_PIPELINE":
        try:
            return PipelineModel.load(str(spark_model_path))
        except Exception as exc:
            print(f"Note: Direct PipelineModel.load unavailable ({type(exc).__name__}); reconstructing from saved config.")

    # Reconstruct exact Spark MLlib pipeline on training split (seed=42)
    df = load_cleaned_spark_df(spark, project_root)
    train_df = df.sampleBy("label", fractions={0.0: 0.8, 1.0: 0.8}, seed=42)

    weights = metadata["class_weights"]
    w0, w1 = float(weights["0.0"]), float(weights["1.0"])
    train_weighted = train_df.withColumn(
        "classWeight", F.when(F.col("label") == 1.0, F.lit(w1)).otherwise(F.lit(w0))
    )

    imputer = Imputer(inputCols=NUM_COLS, outputCols=[f"{c}_imp" for c in NUM_COLS], strategy="median")
    indexers = [StringIndexer(inputCol=c, outputCol=f"{c}_idx", handleInvalid="keep") for c in CAT_COLS]
    encoders = [OneHotEncoder(inputCol=f"{c}_idx", outputCol=f"{c}_ohe", dropLast=True) for c in CAT_COLS]
    assembler = VectorAssembler(
        inputCols=[f"{c}_imp" for c in NUM_COLS] + [f"{c}_ohe" for c in CAT_COLS],
        outputCol="raw_features",
        handleInvalid="keep",
    )
    scaler = StandardScaler(inputCol="raw_features", outputCol="features", withMean=True, withStd=True)
    lr = LogisticRegression(
        featuresCol="features", labelCol="label", weightCol="classWeight",
        maxIter=60, regParam=0.01, elasticNetParam=0.0,
    )
    pipe = Pipeline(stages=[imputer] + indexers + encoders + [assembler, scaler, lr])
    return pipe.fit(train_weighted)


def validate_record(record: dict) -> dict:
    missing = [c for c in REQUIRED_INPUT_COLS if c not in record]
    if missing:
        raise ValueError(f"Missing required input columns: {missing}")

    clean = dict(record)
    for int_col in ["age", "balance", "day", "campaign", "pdays", "previous"]:
        clean[int_col] = int(clean[int_col])
    for str_col in ["job", "marital", "education", "default", "housing", "loan", "contact", "month", "poutcome"]:
        clean[str_col] = str(clean[str_col]).strip().lower()

    clean["was_previously_contacted"] = 0 if clean["pdays"] == -1 else 1
    clean["pdays_clean"] = 0 if clean["pdays"] == -1 else clean["pdays"]
    return clean


def main() -> int:
    parser = argparse.ArgumentParser(description="Predict customer term-deposit subscription using Spark MLlib.")
    parser.add_argument("--json", type=str, default=None, help="JSON string of customer features.")
    args = parser.parse_args()

    project_root = Path(__file__).resolve().parents[1]
    spark = build_spark_session()
    spark.sparkContext.setLogLevel("ERROR")

    try:
        model = load_or_reconstruct_model(spark, project_root)

        if args.json:
            raw_record = json.loads(args.json)
            actual_label = None
        else:
            # Select a real held-out customer record from the 20% test split (seed=42)
            df = load_cleaned_spark_df(spark, project_root)
            train_df = df.sampleBy("label", fractions={0.0: 0.8, 1.0: 0.8}, seed=42)
            test_df = df.join(train_df.select("row_id"), on="row_id", how="left_anti")
            sample_row = test_df.filter(F.col("y") == "yes").limit(1).collect()[0].asDict()
            actual_label = sample_row.get("y")
            raw_record = {k: sample_row[k] for k in REQUIRED_INPUT_COLS}

        validated = validate_record(raw_record)
        with tempfile.NamedTemporaryFile(mode="w", suffix=".csv", newline="", delete=False, encoding="utf-8") as tmp:
            writer = csv.DictWriter(tmp, fieldnames=list(validated.keys()))
            writer.writeheader()
            writer.writerow(validated)
            tmp_path = tmp.name

        try:
            input_df = spark.read.option("header", "true").option("inferSchema", "true").csv(tmp_path)
            pred_row = model.transform(input_df).select("prediction", "probability").collect()[0]
        finally:
            Path(tmp_path).unlink(missing_ok=True)

        pred_label = "yes" if float(pred_row["prediction"]) == 1.0 else "no"
        prob_no = float(pred_row["probability"][0])
        prob_yes = float(pred_row["probability"][1])

        print("=== Customer Subscription Prediction ===")
        print("Input Features:", json.dumps(raw_record))
        if actual_label is not None:
            print(f"Actual Held-Out Outcome: {actual_label}")
        print(f"Predicted Subscription: {pred_label}")
        print(f"Probability (no / yes): {prob_no:.4f} / {prob_yes:.4f}")
        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
