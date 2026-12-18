
"""
Customer Term-Deposit Subscription Prediction Workflow (Spark MLlib).

Loads the persisted Spark MLlib PipelineModel from:
machine_learning/models/final_banking_model/spark_pipeline_model

Validates model metadata and customer input, applies the saved pipeline,
and outputs a yes/no prediction with class probabilities.

IMPORTANT:
    This script only loads the saved model.
    It never retrains or reconstructs the model.

Usage:
    python machine_learning/predict_customer.py

    python machine_learning/predict_customer.py --json '{"age": 58, "job": "retired", "marital": "married", "education": "tertiary", "default": "no", "balance": 2850, "housing": "no", "loan": "no", "contact": "cellular", "day": 15, "month": "oct", "campaign": 1, "pdays": 90, "previous": 1, "poutcome": "success"}'
"""

from __future__ import annotations

import argparse
import csv
import json
import sys
import tempfile
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]

if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from spark.scripts.spark_utils import (
    configure_spark_env,
    build_local_spark_session,
)

configure_spark_env()

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.ml import PipelineModel


# ============================================================
# 1. CUSTOMER INPUT CONFIGURATION
# ============================================================

REQUIRED_INPUT_COLS = [
    "age",
    "job",
    "marital",
    "education",
    "default",
    "balance",
    "housing",
    "loan",
    "contact",
    "day",
    "month",
    "campaign",
    "pdays",
    "previous",
    "poutcome",
]

NUMERIC_INPUT_COLS = [
    "age",
    "balance",
    "day",
    "campaign",
    "pdays",
    "previous",
]

CATEGORICAL_INPUT_COLS = [
    "job",
    "marital",
    "education",
    "default",
    "housing",
    "loan",
    "contact",
    "month",
    "poutcome",
]


# ============================================================
# 2. SPARK SESSION
# ============================================================

def build_spark_session() -> SparkSession:
    """Create the local Spark session for customer prediction."""

    return build_local_spark_session(
        "BankingCustomerPrediction",
        master="local[*]",
        extra_configs={
            "spark.sql.shuffle.partitions": "2",
        },
    )


# ============================================================
# 3. LOAD CLEANED BANKING DATA
# ============================================================

def load_cleaned_spark_df(
    spark: SparkSession,
    project_root: Path,
):
    """
    Load and prepare the original banking dataset.

    The duration feature is deliberately excluded because it is
    unavailable at the intended pre-contact prediction stage.
    """

    raw_csv = project_root / "data" / "raw" / "bank.csv"

    if not raw_csv.is_file():
        raise FileNotFoundError(
            f"Banking dataset not found: {raw_csv}"
        )

    df = (
        spark.read
        .option("header", "true")
        .option("inferSchema", "true")
        .csv(str(raw_csv))
    )

    for column in [
        "job",
        "marital",
        "education",
        "default",
        "housing",
        "loan",
        "contact",
        "month",
        "poutcome",
        "y",
    ]:
        df = df.withColumn(
            column,
            F.lower(F.trim(F.col(column).cast("string"))),
        )

    df = (
        df.drop("duration")
        .withColumn(
            "was_previously_contacted",
            F.when(F.col("pdays") == -1, 0).otherwise(1),
        )
        .withColumn(
            "pdays_clean",
            F.when(F.col("pdays") == -1, 0).otherwise(F.col("pdays")),
        )
        .withColumn(
            "label",
            F.when(F.col("y") == "yes", 1.0).otherwise(0.0),
        )
        .withColumn(
            "row_id",
            F.monotonically_increasing_id(),
        )
    )

    return df


# ============================================================
# 4. LOAD THE PERSISTED SPARK ML PIPELINE
# ============================================================

def load_saved_model(
    spark: SparkSession,
    project_root: Path,
) -> PipelineModel:
    """
    Load the previously trained Spark ML PipelineModel.

    This function never trains, refits, or reconstructs the model.
    A missing or invalid saved artifact causes an explicit error.
    """

    model_dir = (
        project_root
        / "machine_learning"
        / "models"
        / "final_banking_model"
    )

    model_path = model_dir / "spark_pipeline_model"
    metadata_path = model_dir / "model_metadata.json"

    if not metadata_path.is_file():
        raise FileNotFoundError(
            f"Model metadata not found: {metadata_path}"
        )

    if not model_path.is_dir():
        raise FileNotFoundError(
            f"Saved Spark pipeline not found: {model_path}"
        )

    with metadata_path.open("r", encoding="utf-8") as file:
        metadata = json.load(file)

    if metadata.get("spark_save_status") != "SAVED_SPARK_PIPELINE":
        raise RuntimeError(
            "Model metadata does not confirm successful Spark pipeline persistence."
        )

    if metadata.get("leakage_safe") is not True:
        raise RuntimeError(
            "Saved model metadata does not confirm leakage-safe training."
        )

    if "duration" not in metadata.get("excluded_features", []):
        raise RuntimeError(
            "Expected leakage exclusion for 'duration' is missing from metadata."
        )

    print(f"Loading persisted Spark model: {model_path}")

    try:
        model = PipelineModel.load(str(model_path))
    except Exception as exc:
        raise RuntimeError(
            "Failed to load the persisted Spark ML pipeline. "
            "No automatic retraining or reconstruction will be attempted."
        ) from exc

    expected_stages = 22

    if len(model.stages) != expected_stages:
        raise RuntimeError(
            f"Unexpected pipeline stage count: {len(model.stages)}. "
            f"Expected {expected_stages}."
        )

    print("MODEL_LOAD_STATUS: SUCCESS")
    print(f"PIPELINE_STAGE_COUNT: {len(model.stages)}")
    print("MODEL_SOURCE: SAVED_PIPELINE_ARTIFACT")
    print("AUTOMATIC_RETRAINING: DISABLED")

    return model


# ============================================================
# 5. CUSTOMER INPUT VALIDATION
# ============================================================

def validate_record(record: dict) -> dict:
    """Validate and normalize a single customer record."""

    if not isinstance(record, dict):
        raise ValueError("Customer input must be a JSON object.")

    missing = [
        column
        for column in REQUIRED_INPUT_COLS
        if column not in record
    ]

    if missing:
        raise ValueError(
            f"Missing required input columns: {missing}"
        )

    clean = dict(record)

    for column in NUMERIC_INPUT_COLS:
        try:
            clean[column] = int(clean[column])
        except (TypeError, ValueError) as exc:
            raise ValueError(
                f"Invalid integer value for '{column}': {clean[column]}"
            ) from exc

    for column in CATEGORICAL_INPUT_COLS:
        if clean[column] is None:
            raise ValueError(
                f"Categorical input '{column}' cannot be null."
            )

        clean[column] = str(clean[column]).strip().lower()

        if not clean[column]:
            raise ValueError(
                f"Categorical input '{column}' cannot be empty."
            )

    if clean["age"] <= 0:
        raise ValueError("Customer age must be positive.")

    if clean["campaign"] < 0 or clean["previous"] < 0:
        raise ValueError(
            "Campaign and previous contact counts cannot be negative."
        )

    if clean["day"] < 1 or clean["day"] > 31:
        raise ValueError("Day must be between 1 and 31.")

    if clean["pdays"] < -1:
        raise ValueError("pdays must be -1 or a non-negative number.")

    clean["was_previously_contacted"] = (
        0 if clean["pdays"] == -1 else 1
    )

    clean["pdays_clean"] = (
        0 if clean["pdays"] == -1 else clean["pdays"]
    )

    return clean


# ============================================================
# 6. SELECT A REAL HELD-OUT CUSTOMER
# ============================================================

def get_held_out_customer(
    spark: SparkSession,
    project_root: Path,
):
    """
    Select one actual subscribed customer from the original
    deterministic 20% held-out test split.
    """

    df = load_cleaned_spark_df(spark, project_root)

    train_df = df.sampleBy(
        "label",
        fractions={
            0.0: 0.8,
            1.0: 0.8,
        },
        seed=42,
    )

    test_df = df.join(
        train_df.select("row_id"),
        on="row_id",
        how="left_anti",
    )

    sample_rows = (
        test_df
        .filter(F.col("y") == "yes")
        .limit(1)
        .collect()
    )

    if not sample_rows:
        raise RuntimeError(
            "No subscribed customer was found in the held-out test split."
        )

    sample_row = sample_rows[0].asDict()

    actual_label = sample_row.get("y")

    raw_record = {
        column: sample_row[column]
        for column in REQUIRED_INPUT_COLS
    }

    return raw_record, actual_label


# ============================================================
# 7. GENERATE CUSTOMER PREDICTION
# ============================================================

def predict_customer(
    spark: SparkSession,
    model: PipelineModel,
    record: dict,
) -> dict:
    """Apply the saved Spark ML pipeline to one customer."""

    validated = validate_record(record)

    tmp_path = None

    try:
        with tempfile.NamedTemporaryFile(
            mode="w",
            suffix=".csv",
            newline="",
            delete=False,
            encoding="utf-8",
        ) as tmp:

            writer = csv.DictWriter(
                tmp,
                fieldnames=list(validated.keys()),
            )

            writer.writeheader()
            writer.writerow(validated)

            tmp_path = tmp.name

        input_df = (
            spark.read
            .option("header", "true")
            .option("inferSchema", "true")
            .csv(tmp_path)
        )

        pred_row = (
            model.transform(input_df)
            .select("prediction", "probability")
            .collect()[0]
        )

        prediction = float(pred_row["prediction"])

        probabilities = pred_row["probability"]

        pred_label = "yes" if prediction == 1.0 else "no"

        return {
            "prediction": pred_label,
            "probability_no": float(probabilities[0]),
            "probability_yes": float(probabilities[1]),
            "input_features": validated,
        }

    finally:
        if tmp_path is not None:
            Path(tmp_path).unlink(missing_ok=True)


# ============================================================
# 8. MAIN EXECUTION
# ============================================================

def main() -> int:

    parser = argparse.ArgumentParser(
        description=(
            "Predict customer term-deposit subscription "
            "using a persisted Spark MLlib pipeline."
        )
    )

    parser.add_argument(
        "--json",
        type=str,
        default=None,
        help="JSON string containing customer features.",
    )

    args = parser.parse_args()

    project_root = PROJECT_ROOT

    spark = build_spark_session()

    spark.sparkContext.setLogLevel("ERROR")

    try:

        # Load the existing persisted model only.
        model = load_saved_model(
            spark,
            project_root,
        )

        if args.json:

            try:
                raw_record = json.loads(args.json)
            except json.JSONDecodeError as exc:
                raise ValueError(
                    f"Invalid JSON customer input: {exc}"
                ) from exc

            actual_label = None

        else:

            raw_record, actual_label = get_held_out_customer(
                spark,
                project_root,
            )

        result = predict_customer(
            spark,
            model,
            raw_record,
        )

        print("\n=== Customer Subscription Prediction ===")

        print(
            "Input Features:",
            json.dumps(result["input_features"]),
        )

        if actual_label is not None:
            print(
                f"Actual Held-Out Outcome: {actual_label}"
            )

        print(
            f"Predicted Subscription: {result['prediction']}"
        )

        print(
            "Probability (no / yes): "
            f"{result['probability_no']:.4f} / "
            f"{result['probability_yes']:.4f}"
        )

        print("PREDICTION_STATUS: SUCCESS")

        return 0

    except Exception as exc:

        print(
            f"PREDICTION_ERROR: {type(exc).__name__}: {exc}",
            file=sys.stderr,
        )

        return 1

    finally:

        spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
