"""Minimal Spark Python worker diagnostic test."""

from __future__ import annotations

import os
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from spark.scripts.spark_utils import build_local_spark_session


def main() -> int:
    spark = build_local_spark_session("PythonWorkerDiagnosticTest", master="local[2]")
    spark.sparkContext.setLogLevel("WARN")
    print(f"Using sys.executable: {sys.executable}")
    print(f"PYSPARK_PYTHON={os.environ.get('PYSPARK_PYTHON')}")
    print(f"PYSPARK_DRIVER_PYTHON={os.environ.get('PYSPARK_DRIVER_PYTHON')}")

    try:
        # 1. Simple Python RDD transformation using map()
        rdd = spark.sparkContext.parallelize([1, 2, 3, 4, 5], numSlices=2)
        mapped = rdd.map(lambda x: (x, x * x)).collect()
        print("RDD map() result:", mapped)

        # 2. Small DataFrame operation
        df = spark.createDataFrame([(1, "alpha"), (2, "beta"), (3, "gamma")], ["id", "label"])
        df_filtered = df.filter(df.id >= 2).collect()
        print("DataFrame result:", [(r["id"], r["label"]) for r in df_filtered])

        print("SUCCESS: Minimal Spark Python worker test passed.")
        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
