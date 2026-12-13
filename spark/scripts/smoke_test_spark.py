"""Independent Spark smoke test (Step 4)."""

from __future__ import annotations

import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from spark.scripts.spark_utils import build_local_spark_session


def main() -> int:
    spark = build_local_spark_session("SparkSmokeTest", master="local[2]")
    spark.sparkContext.setLogLevel("WARN")
    try:
        driver_host = spark.conf.get("spark.driver.host")
        row_count = spark.range(10).count()
        print(f"Python executable: {sys.executable}")
        print(f"Spark version: {spark.version}")
        print(f"Spark master: {spark.sparkContext.master}")
        print(f"Spark hostname: {driver_host}")
        print(f"Test row count: {row_count}")
        assert row_count == 10, f"Expected 10, got {row_count}"
        print("SPARK TEST PASSED")
        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
