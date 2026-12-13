"""
Bank Marketing Dataset Profiling & Validation Script (PySpark).

Reads data/raw/bank.csv, validates schema against the expected 17 columns,
computes shape, missing values, duplicates, unique counts, target class
distribution, and summary statistics, and writes documentation/dataset_validation.md.
"""

from __future__ import annotations

import os
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from spark.scripts.spark_utils import configure_spark_env, build_local_spark_session

configure_spark_env()
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, StringType

EXPECTED_COLUMNS = [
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
    "duration",
    "campaign",
    "pdays",
    "previous",
    "poutcome",
    "y",
]

NUMERICAL_COLS = ["age", "balance", "day", "duration", "campaign", "pdays", "previous"]
CATEGORICAL_COLS = [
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
TARGET_COL = "y"


def build_spark_session() -> SparkSession:
    """Create a local SparkSession for dataset profiling."""
    return build_local_spark_session("BankDatasetValidation", master="local[*]")


def main() -> int:
    project_root = Path(__file__).resolve().parents[2]
    data_path = project_root / "data" / "raw" / "bank.csv"
    report_path = project_root / "documentation" / "dataset_validation.md"

    if not data_path.exists():
        print(f"ERROR: Dataset not found at {data_path}", file=sys.stderr)
        return 1

    spark = build_spark_session()
    spark.sparkContext.setLogLevel("ERROR")

    try:
        df = (
            spark.read.option("header", "true")
            .option("inferSchema", "true")
            .csv(str(data_path))
        )

        actual_cols = df.columns
        row_count = df.count()
        col_count = len(actual_cols)
        schema_match = actual_cols == EXPECTED_COLUMNS

        distinct_count = df.distinct().count()
        duplicate_count = row_count - distinct_count

        # Missing / null / empty string counts per column
        missing_rows = []
        for col_name, dtype in df.dtypes:
            null_cnt = df.filter(
                F.col(col_name).isNull() | (F.trim(F.col(col_name).cast("string")) == "")
            ).count()
            unique_cnt = df.select(col_name).distinct().count()
            missing_rows.append((col_name, dtype, null_cnt, unique_cnt))

        # Target distribution
        target_dist = (
            df.groupBy(TARGET_COL)
            .count()
            .withColumn("percentage", F.round((F.col("count") / F.lit(row_count)) * 100, 2))
            .orderBy(TARGET_COL)
            .collect()
        )

        # Numerical summary stats
        summary_df = df.select(NUMERICAL_COLS).summary(
            "count", "mean", "stddev", "min", "25%", "50%", "75%", "max"
        )
        summary_rows = summary_df.collect()

        # Categorical top values & 'unknown' counts
        cat_details = []
        for c in CATEGORICAL_COLS:
            unknown_cnt = df.filter(F.col(c) == "unknown").count()
            top_vals = (
                df.groupBy(c)
                .count()
                .orderBy(F.desc("count"))
                .limit(5)
                .collect()
            )
            top_str = ", ".join(f"`{r[c]}` ({r['count']})" for r in top_vals)
            cat_details.append((c, unknown_cnt, top_str))

        # Build markdown report
        lines = [
            "# Dataset Validation Report: `bank.csv`",
            "",
            f"**Source File:** `{data_path.relative_to(project_root)}`  ",
            f"**Engine:** Apache Spark `{spark.version}` (PySpark)",
            "",
            "---",
            "",
            "## 1. Dataset Shape & Schema Verification",
            "",
            f"- **Total Rows:** `{row_count}`",
            f"- **Total Columns:** `{col_count}`",
            f"- **Expected Columns (17):** `{', '.join(EXPECTED_COLUMNS)}`",
            f"- **Actual Columns ({col_count}):** `{', '.join(actual_cols)}`",
            f"- **Exact Schema Order Match:** `{'YES' if schema_match else 'NO'}`",
            f"- **Exact Duplicate Rows:** `{duplicate_count}`",
            "",
            "---",
            "",
            "## 2. Column Profiling (Types, Missing Values & Cardinality)",
            "",
            "| # | Column | Inferred Spark Type | Feature Role | Null / Empty Count | Unique Values |",
            "| :--- | :--- | :--- | :--- | ---: | ---: |",
        ]

        for idx, (col_name, dtype, null_cnt, unique_cnt) in enumerate(missing_rows, start=1):
            if col_name == TARGET_COL:
                role = "Target"
            elif col_name in NUMERICAL_COLS:
                role = "Numerical"
            else:
                role = "Categorical"
            lines.append(
                f"| {idx} | `{col_name}` | `{dtype}` | {role} | {null_cnt} | {unique_cnt} |"
            )

        lines.extend([
            "",
            "---",
            "",
            "## 3. Target Class Distribution (`y`)",
            "",
            "| Class (`y`) | Count | Percentage (%) |",
            "| :--- | ---: | ---: |",
        ])
        for r in target_dist:
            lines.append(f"| `{r[TARGET_COL]}` | {r['count']} | {r['percentage']}% |")

        lines.extend([
            "",
            "> **Note:** The dataset is imbalanced (~88.5% `no` vs ~11.5% `yes`), which will be addressed during Phase 2 modeling (e.g., class weights, stratified splitting, ROC-AUC / PR-AUC metrics).",
            "",
            "---",
            "",
            "## 4. Numerical Features Statistical Summary",
            "",
            "| Statistic | " + " | ".join(f"`{c}`" for c in NUMERICAL_COLS) + " |",
            "| :--- | " + " | ".join("---:" for _ in NUMERICAL_COLS) + " |",
        ])

        for row in summary_rows:
            stat = row["summary"]
            vals = []
            for c in NUMERICAL_COLS:
                v = row[c]
                if stat in ("mean", "stddev") and v is not None:
                    vals.append(f"{float(v):.2f}")
                else:
                    vals.append(str(v))
            lines.append(f"| **{stat}** | " + " | ".join(vals) + " |")

        lines.extend([
            "",
            "---",
            "",
            "## 5. Categorical Features Overview",
            "",
            "| Column | `'unknown'` Count | Top Values (Count) |",
            "| :--- | ---: | :--- |",
        ])
        for c, unknown_cnt, top_str in cat_details:
            lines.append(f"| `{c}` | {unknown_cnt} | {top_str} |")

        lines.append("")
        report_path.parent.mkdir(parents=True, exist_ok=True)
        report_path.write_text("\n".join(lines), encoding="utf-8")

        print(f"Validation complete: {row_count} rows, {col_count} columns.")
        print(f"Schema match: {schema_match}, Duplicates: {duplicate_count}")
        print(f"Report written to: {report_path}")
        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
