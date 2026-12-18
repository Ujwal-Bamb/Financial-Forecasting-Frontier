
"""
Spark Structured Streaming Processor for Chunked bank.csv Records.

Reads chunked CSV files derived from data/raw/bank.csv with simulated
event_timestamp values for event-time windowing and watermarking.

Computes:
  1. Average balance and duration by job.
  2. 10-second and 1-minute event-time window counts and average balance.
  3. High-balance records using a fixed demonstration threshold.
  4. Event-time watermarking for late/out-of-order simulated events.
  5. Predictions using the previously persisted Spark MLlib PipelineModel.

Important:
  - event_timestamp is simulated; the original dataset has no timestamp.
  - duration is excluded from predictive model features.
  - The prediction target is term-deposit subscription (y), not fraud.
  - Numeric validation boundaries reflect the observed bank.csv dataset.
"""

from __future__ import annotations

import argparse
import logging
import sys
from pathlib import Path
from typing import Dict, Tuple

PROJECT_ROOT = Path(__file__).resolve().parents[2]

if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from spark.scripts.spark_utils import (
    configure_spark_env,
    build_local_spark_session,
)

configure_spark_env()

from pyspark.ml import PipelineModel
from pyspark.ml.functions import vector_to_array
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

CAT_COLS = [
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

NUM_RAW_COLS = [
    "age",
    "balance",
    "day",
    "campaign",
    "pdays",
    "previous",
]

DEFAULT_MODEL_PATH = (
    PROJECT_ROOT
    / "machine_learning"
    / "models"
    / "final_banking_model"
    / "spark_pipeline_model"
)

# Observed categorical values in the supplied bank.csv dataset.
CATEGORY_VALUES = {
    "job": [
        "admin.",
        "blue-collar",
        "entrepreneur",
        "housemaid",
        "management",
        "retired",
        "self-employed",
        "services",
        "student",
        "technician",
        "unemployed",
        "unknown",
    ],
    "marital": ["divorced", "married", "single"],
    "education": ["primary", "secondary", "tertiary", "unknown"],
    "default": ["no", "yes"],
    "housing": ["no", "yes"],
    "loan": ["no", "yes"],
    "contact": ["cellular", "telephone", "unknown"],
    "month": [
        "apr", "aug", "dec", "feb", "jan", "jul",
        "jun", "mar", "may", "nov", "oct", "sep",
    ],
    "poutcome": ["failure", "other", "success", "unknown"],
}

# Observed numeric boundaries in bank.csv.
# These are dataset validation boundaries, not universal business rules.
NUMERIC_RANGES = {
    "age": (19, 87),
    "balance": (-3313, 71188),
    "day": (1, 31),
    "campaign": (1, 50),
    "pdays": (-1, 871),
    "previous": (0, 25),
}

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)

logger = logging.getLogger("streaming_processor")


BANK_CHUNK_SCHEMA = StructType(
    [
        StructField("age", IntegerType(), nullable=True),
        StructField("job", StringType(), nullable=True),
        StructField("marital", StringType(), nullable=True),
        StructField("education", StringType(), nullable=True),
        StructField("default", StringType(), nullable=True),
        StructField("balance", DoubleType(), nullable=True),
        StructField("housing", StringType(), nullable=True),
        StructField("loan", StringType(), nullable=True),
        StructField("contact", StringType(), nullable=True),
        StructField("day", IntegerType(), nullable=True),
        StructField("month", StringType(), nullable=True),
        StructField("duration", DoubleType(), nullable=True),
        StructField("campaign", IntegerType(), nullable=True),
        StructField("pdays", IntegerType(), nullable=True),
        StructField("previous", IntegerType(), nullable=True),
        StructField("poutcome", StringType(), nullable=True),
        StructField("y", StringType(), nullable=True),
        StructField("event_timestamp", StringType(), nullable=True),
    ]
)


def build_spark_session(
    app_name: str = "BankChunkStructuredStreaming",
) -> SparkSession:
    """Build the local Spark session used by the streaming demonstrations."""

    return build_local_spark_session(
        app_name=app_name,
        master="local[2]",
        extra_configs={
            "spark.sql.shuffle.partitions": "2",
        },
    )


def transform_bank_stream(
    raw_df: DataFrame,
    watermark_duration: str = "30 seconds",
    anomaly_balance_threshold: float = 10000.0,
) -> Tuple[DataFrame, DataFrame, DataFrame, DataFrame]:
    """
    Transform bank.csv chunk records.

    Returns:
        job_agg_df:
            Average balance and duration grouped by job.

        win_10s_df:
            10-second event-time window counts and average balance.

        win_1m_df:
            1-minute event-time window counts and average balance.

        anomalies_df:
            Records whose account balance is at least the specified threshold.

    Watermarking is applied to event-time window aggregations.
    The job-level aggregation is not an event-time window aggregation.
    """

    required_columns = {
        "event_timestamp",
        "job",
        "balance",
        "duration",
        "age",
        "y",
    }

    missing = required_columns.difference(raw_df.columns)

    if missing:
        raise ValueError(
            f"Missing columns required for stream transformation: "
            f"{sorted(missing)}"
        )

    parsed = (
        raw_df
        .withColumn(
            "event_time",
            F.to_timestamp(F.col("event_timestamp")),
        )
        .filter(F.col("event_time").isNotNull())
    )

    # Job aggregation is a regular keyed aggregation.
    # It does not use the event-time watermark.
    job_agg_df = (
        parsed
        .groupBy("job")
        .agg(
            F.count("*").alias("record_count"),
            F.round(F.avg("balance"), 2).alias("avg_balance"),
            F.round(F.avg("duration"), 2).alias("avg_duration_sec"),
        )
    )

    # Watermark applies to event-time window aggregations.
    watermarked = parsed.withWatermark(
        "event_time",
        watermark_duration,
    )

    win_10s_df = (
        watermarked
        .groupBy(
            F.window("event_time", "10 seconds").alias("w")
        )
        .agg(
            F.count("*").alias("tx_count"),
            F.round(F.avg("balance"), 2).alias("avg_balance"),
        )
        .select(
            F.col("w.start").cast("string").alias("window_start"),
            F.col("w.end").cast("string").alias("window_end"),
            "tx_count",
            "avg_balance",
        )
    )

    win_1m_df = (
        watermarked
        .groupBy(
            F.window("event_time", "1 minute").alias("w")
        )
        .agg(
            F.count("*").alias("tx_count"),
            F.round(F.avg("balance"), 2).alias("avg_balance"),
        )
        .select(
            F.col("w.start").cast("string").alias("window_start"),
            F.col("w.end").cast("string").alias("window_end"),
            "tx_count",
            "avg_balance",
        )
    )

    # Fixed threshold used for this demonstration.
    anomalies_df = (
        parsed
        .filter(
            F.col("balance") >= F.lit(anomaly_balance_threshold)
        )
        .select(
            "age",
            "job",
            "balance",
            "duration",
            "y",
            F.col("event_time").cast("string").alias("event_time"),
        )
    )

    return job_agg_df, win_10s_df, win_1m_df, anomalies_df


def load_persisted_pipeline_model(
    model_path: Path = DEFAULT_MODEL_PATH,
) -> PipelineModel:
    """
    Load the previously trained Spark MLlib PipelineModel.

    This function never trains or reconstructs a model.
    """

    if not model_path.exists():
        raise FileNotFoundError(
            f"Persisted Spark PipelineModel not found: {model_path}"
        )

    model = PipelineModel.load(str(model_path))

    logger.info(
        "Successfully loaded persisted PipelineModel with %d stages.",
        len(model.stages),
    )

    return model


def prepare_ml_streaming_features(
    raw_df: DataFrame,
) -> Tuple[DataFrame, DataFrame]:
    """
    Validate and prepare streaming records for the persisted MLlib model.

    Validation includes:
      - Required predictive feature columns.
      - Missing and invalid numerical values.
      - Observed numerical dataset boundaries.
      - Categorical vocabulary validation.
      - Optional target validation when y is present.

    Feature preparation:
      - Lowercase and trim categorical fields.
      - Exclude duration from model features.
      - Convert pdays=-1 into pdays_clean=0.
      - Create was_previously_contacted.

    Returns:
        valid_df, rejected_df

    Invalid records are retained in rejected_df with a rejection_reason.
    """

    required_columns = set(CAT_COLS + NUM_RAW_COLS)

    missing_columns = required_columns.difference(raw_df.columns)

    if missing_columns:
        raise ValueError(
            "Input DataFrame is missing required ML feature columns: "
            f"{sorted(missing_columns)}"
        )

    df = raw_df

    # Normalize categorical features.
    for col_name in CAT_COLS:
        df = df.withColumn(
            col_name,
            F.lower(
                F.trim(
                    F.col(col_name).cast("string")
                )
            ),
        )

    # Normalize optional target.
    if "y" in df.columns:
        df = df.withColumn(
            "y",
            F.lower(
                F.trim(
                    F.col("y").cast("string")
                )
            ),
        )

    invalid_conditions = []

    # Numeric null, NaN and range validation.
    for col_name in NUM_RAW_COLS:
        numeric_col = F.col(col_name).cast("double")

        lower, upper = NUMERIC_RANGES[col_name]

        invalid_condition = (
            numeric_col.isNull()
            | F.isnan(numeric_col)
            | (numeric_col < F.lit(lower))
            | (numeric_col > F.lit(upper))
        )

        invalid_conditions.append(
            (
                col_name,
                invalid_condition,
            )
        )

    # Categorical vocabulary validation.
    for col_name in CAT_COLS:
        allowed_values = CATEGORY_VALUES[col_name]

        invalid_condition = (
            F.col(col_name).isNull()
            | (F.length(F.col(col_name)) == 0)
            | (~F.col(col_name).isin(allowed_values))
        )

        invalid_conditions.append(
            (
                col_name,
                invalid_condition,
            )
        )

    # y is optional for prediction. If supplied, it must be yes/no.
    if "y" in df.columns:
        invalid_y = (
            F.col("y").isNotNull()
            & (~F.col("y").isin(["yes", "no"]))
        )

        invalid_conditions.append(
            (
                "y",
                invalid_y,
            )
        )

    # Create an individual reason for every invalid field.
    reason_expressions = [
        F.when(
            condition,
            F.lit(column_name),
        )
        for column_name, condition in invalid_conditions
    ]

    df_with_reasons = df.withColumn(
        "rejection_reason",
        F.concat_ws(
            ", ",
            *reason_expressions,
        ),
    )

    rejected_df = (
        df_with_reasons
        .filter(F.length(F.col("rejection_reason")) > 0)
    )

    valid_df = (
        df_with_reasons
        .filter(F.length(F.col("rejection_reason")) == 0)
        .drop("rejection_reason")
        .withColumn(
            "was_previously_contacted",
            F.when(F.col("pdays") == -1, 0).otherwise(1),
        )
        .withColumn(
            "pdays_clean",
            F.when(F.col("pdays") == -1, 0).otherwise(F.col("pdays")),
        )
    )

    return valid_df, rejected_df


def score_bank_stream(
    raw_df: DataFrame,
    model: PipelineModel,
) -> Tuple[DataFrame, DataFrame]:
    """
    Score streaming records using the persisted PipelineModel.

    duration is excluded from model input to avoid post-contact leakage.

    Returns:
        predictions_df, rejected_df
    """

    valid_df, rejected_df = prepare_ml_streaming_features(raw_df)

    model_input_df = (
        valid_df.drop("duration")
        if "duration" in valid_df.columns
        else valid_df
    )

    scored = (
        model
        .transform(model_input_df)
        .withColumn(
            "prob_arr",
            vector_to_array(F.col("probability")),
        )
    )

    keep_cols = [
        column
        for column in [
            "age",
            "job",
            "marital",
            "education",
            "balance",
            "poutcome",
            "y",
            "event_timestamp",
        ]
        if column in scored.columns
    ]

    predictions_df = scored.select(
        *keep_cols,
        F.col("prediction")
        .cast("double")
        .alias("prediction_class"),
        F.when(
            F.col("prediction") == 1.0,
            F.lit("yes"),
        )
        .otherwise(F.lit("no"))
        .alias("predicted_y"),
        F.round(
            F.col("prob_arr").getItem(0),
            4,
        ).alias("prob_no"),
        F.round(
            F.col("prob_arr").getItem(1),
            4,
        ).alias("prob_yes"),
    )

    return predictions_df, rejected_df


def run_live_structured_streaming(
    input_dir: Path,
    checkpoint_dir: Path,
    watermark_duration: str = "30 seconds",
    model_path: Path = DEFAULT_MODEL_PATH,
    include_predictions: bool = True,
    include_extra_aggs: bool = True,
) -> Dict[str, dict]:
    """
    Execute genuine Spark Structured Streaming readStream queries.

    Each query has its own checkpoint directory.

    Existing checkpoint directory names are preserved:
      - bank_1m
      - bank_job_agg
      - bank_10s
      - bank_predictions

    availableNow=True processes available input files and then terminates.
    """

    if not input_dir.exists():
        raise FileNotFoundError(
            f"Input directory not found: {input_dir}"
        )

    if not input_dir.is_dir():
        raise NotADirectoryError(
            f"Input path is not a directory: {input_dir}"
        )

    spark = build_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    queries = []
    progress: Dict[str, dict] = {}

    try:

        def _new_stream() -> DataFrame:
            return (
                spark.readStream
                .schema(BANK_CHUNK_SCHEMA)
                .option("header", "true")
                .option("maxFilesPerTrigger", 1)
                .csv(str(input_dir))
            )

        # ---------------------------------------------------------
        # 1. One-minute event-time aggregation.
        # ---------------------------------------------------------

        _, _, win_1m_df, _ = transform_bank_stream(
            _new_stream(),
            watermark_duration=watermark_duration,
        )

        q_1m = (
            win_1m_df.writeStream
            .queryName("bank_1m_windows")
            .outputMode("update")
            .format("console")
            .option(
                "checkpointLocation",
                str(checkpoint_dir / "bank_1m"),
            )
            .trigger(availableNow=True)
            .start()
        )

        queries.append(q_1m)
        q_1m.awaitTermination()

        progress["bank_1m_windows"] = q_1m.lastProgress

        # ---------------------------------------------------------
        # 2. Job-level aggregation and 10-second windows.
        # ---------------------------------------------------------

        if include_extra_aggs:

            job_agg_df, _, _, _ = transform_bank_stream(
                _new_stream(),
                watermark_duration=watermark_duration,
            )

            q_job = (
                job_agg_df.writeStream
                .queryName("bank_job_agg")
                .outputMode("update")
                .format("console")
                .option("truncate", "false")
                .option(
                    "checkpointLocation",
                    str(checkpoint_dir / "bank_job_agg"),
                )
                .trigger(availableNow=True)
                .start()
            )

            queries.append(q_job)
            q_job.awaitTermination()

            progress["bank_job_agg"] = q_job.lastProgress

            _, win_10s_df, _, _ = transform_bank_stream(
                _new_stream(),
                watermark_duration=watermark_duration,
            )

            q_10s = (
                win_10s_df.writeStream
                .queryName("bank_10s_windows")
                .outputMode("update")
                .format("console")
                .option("truncate", "false")
                .option(
                    "checkpointLocation",
                    str(checkpoint_dir / "bank_10s"),
                )
                .trigger(availableNow=True)
                .start()
            )

            queries.append(q_10s)
            q_10s.awaitTermination()

            progress["bank_10s_windows"] = q_10s.lastProgress

        # ---------------------------------------------------------
        # 3. Persisted MLlib model scoring.
        # ---------------------------------------------------------

        if include_predictions:

            model = load_persisted_pipeline_model(model_path)

            logger.info(
                "Loaded persisted PipelineModel (%d stages) from %s",
                len(model.stages),
                model_path,
            )

            predictions_df, rejected_df = score_bank_stream(
                _new_stream(),
                model,
            )

            q_pred = (
                predictions_df.writeStream
                .queryName("bank_predictions")
                .outputMode("append")
                .format("console")
                .option("numRows", 10)
                .option("truncate", "false")
                .option(
                    "checkpointLocation",
                    str(checkpoint_dir / "bank_predictions"),
                )
                .trigger(availableNow=True)
                .start()
            )

            queries.append(q_pred)
            q_pred.awaitTermination()

            progress["bank_predictions"] = q_pred.lastProgress

            logger.info(
                "Prediction query completed. Rejected records are "
                "available through score_bank_stream's rejected_df."
            )

        return progress

    finally:

        for query in queries:
            if query.isActive:
                query.stop()

        spark.stop()


def main() -> int:
    parser = argparse.ArgumentParser(
        description=(
            "Spark Structured Streaming processor for bank.csv chunks."
        )
    )

    parser.add_argument(
        "--input-dir",
        type=str,
        default="data/streaming/bank_chunks",
    )

    parser.add_argument(
        "--checkpoint-dir",
        type=str,
        default="data/streaming/checkpoints",
    )

    args = parser.parse_args()

    input_path = Path(args.input_dir)

    checkpoint_path = Path(args.checkpoint_dir)

    input_dir = (
        input_path
        if input_path.is_absolute()
        else PROJECT_ROOT / input_path
    )

    checkpoint_dir = (
        checkpoint_path
        if checkpoint_path.is_absolute()
        else PROJECT_ROOT / checkpoint_path
    )

    run_live_structured_streaming(
        input_dir=input_dir,
        checkpoint_dir=checkpoint_dir,
    )

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
