"""
Distributed Data Cleaning and Preprocessing Script (PySpark).

Reads data/raw/bank.csv, validates schema & target values, handles duplicates,
normalizes string columns, flags/handles special values (e.g., pdays == -1),
prevents target/post-contact feature leakage (excludes `duration` from the
primary dataset), and writes cleaned Parquet outputs to:
  - data/processed/bank_cleaned/ (primary, without `duration`)
  - data/processed/bank_cleaned_with_duration/ (secondary comparison)
"""

from __future__ import annotations

import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from spark.scripts.spark_utils import configure_spark_env, build_local_spark_session

configure_spark_env()
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType

EXPECTED_COLUMNS = [
    "age", "job", "marital", "education", "default", "balance",
    "housing", "loan", "contact", "day", "month", "duration",
    "campaign", "pdays", "previous", "poutcome", "y",
]

INT_COLS = ["age", "balance", "day", "duration", "campaign", "pdays", "previous"]
STR_COLS = ["job", "marital", "education", "default", "housing", "loan", "contact", "month", "poutcome", "y"]


def build_spark_session() -> SparkSession:
    return build_local_spark_session("BankingDataPreprocessing", master="local[*]")


def save_parquet_safe(df: DataFrame, output_dir: Path) -> None:
    """Write DataFrame to Parquet, falling back to PyArrow on Windows if winutils.exe is absent."""
    output_dir.mkdir(parents=True, exist_ok=True)
    try:
        df.write.mode("overwrite").parquet(str(output_dir))
        print(f"Saved Spark Parquet to {output_dir}")
    except Exception as exc:
        print(f"Spark native Parquet write unavailable on Windows ({type(exc).__name__}); using PyArrow Parquet fallback.")
        for old_file in output_dir.glob("*.parquet"):
            old_file.unlink()
        pdf = df.toPandas()
        pdf.to_parquet(output_dir / "bank_cleaned.parquet", index=False)
        print(f"Saved PyArrow Parquet to {output_dir / 'bank_cleaned.parquet'}")


def main() -> int:
    project_root = Path(__file__).resolve().parents[2]
    raw_path = project_root / "data" / "raw" / "bank.csv"
    primary_out = project_root / "data" / "processed" / "bank_cleaned"
    secondary_out = project_root / "data" / "processed" / "bank_cleaned_with_duration"

    if not raw_path.exists():
        print(f"ERROR: Raw dataset not found at {raw_path}", file=sys.stderr)
        return 1

    spark = build_spark_session()
    spark.sparkContext.setLogLevel("ERROR")

    try:
        df = (
            spark.read.option("header", "true")
            .option("inferSchema", "true")
            .csv(str(raw_path))
        )

        if df.columns != EXPECTED_COLUMNS:
            print(f"ERROR: Unexpected schema {df.columns}", file=sys.stderr)
            return 1

        initial_count = df.count()

        # 1. Trim and lowercase categorical + target strings
        for col_name in STR_COLS:
            df = df.withColumn(col_name, F.lower(F.trim(F.col(col_name).cast("string"))))

        # 2. Enforce explicit integer types
        for col_name in INT_COLS:
            df = df.withColumn(col_name, F.col(col_name).cast(IntegerType()))

        # 3. Drop rows with null values in any required column
        df = df.dropna()
        after_null_count = df.count()

        # 4. Remove exact duplicate rows
        df = df.dropDuplicates()
        after_dedup_count = df.count()

        # 5. Validate target column ('yes' / 'no') and invalid domain values
        df = df.filter(F.col("y").isin("yes", "no"))
        df = df.filter((F.col("age") >= 18) & (F.col("duration") >= 0) & (F.col("campaign") >= 1))
        valid_count = df.count()

        # 6. Feature engineering for domain-specific sentinel values:
        # pdays == -1 means customer was not previously contacted
        df = df.withColumn("was_previously_contacted", F.when(F.col("pdays") == -1, 0).otherwise(1))
        df = df.withColumn("pdays_clean", F.when(F.col("pdays") == -1, 0).otherwise(F.col("pdays")))

        # 7. Binary numeric label (1.0 for 'yes', 0.0 for 'no')
        df = df.withColumn("label", F.when(F.col("y") == "yes", 1.0).otherwise(0.0))

        # 8. Leakage-safe primary dataset (exclude `duration`, which is only known post-contact)
        primary_cols = [c for c in df.columns if c != "duration"]
        df_primary = df.select(primary_cols)

        print(
            f"Preprocessing summary: initial={initial_count}, "
            f"after_null={after_null_count}, after_dedup={after_dedup_count}, valid={valid_count}"
        )
        print(f"Primary (leakage-safe, no duration) columns ({len(df_primary.columns)}): {df_primary.columns}")
        print(f"Secondary (with duration) columns ({len(df.columns)}): {df.columns}")

        save_parquet_safe(df_primary, primary_out)
        save_parquet_safe(df, secondary_out)
        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
