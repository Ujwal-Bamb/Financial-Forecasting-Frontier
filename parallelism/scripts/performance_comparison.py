"""
Controlled Spark Data Parallelism Performance Comparison.

Measures median, min, and max execution times across repeated runs (with warm-up)
for different partition counts, transformations, and cached vs. uncached execution
on data/raw/bank.csv. Note: local[*] timings reflect JVM/overhead on a single machine,
not multi-node cluster scaling.
"""

from __future__ import annotations

import logging
import os
import platform
import statistics
import sys
import time
from pathlib import Path
import pandas as pd

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from spark.scripts.spark_utils import configure_spark_env, build_local_spark_session

configure_spark_env()
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("performance_comparison")


def build_spark_session() -> SparkSession:
    return build_local_spark_session(
        "BankingParallelismBenchmark",
        master="local[*]",
        extra_configs={"spark.sql.shuffle.partitions": "4"},
    )


def benchmark(fn, repeats: int = 5) -> dict:
    # Warm-up run
    fn()
    times = []
    for _ in range(repeats):
        t0 = time.perf_counter()
        fn()
        times.append(time.perf_counter() - t0)
    return {
        "median_sec": round(statistics.median(times), 4),
        "min_sec": round(min(times), 4),
        "max_sec": round(max(times), 4),
    }


def main() -> int:
    project_root = Path(__file__).resolve().parents[2]
    data_path = project_root / "data" / "raw" / "bank.csv"
    out_dir = project_root / "parallelism" / "outputs"
    out_dir.mkdir(parents=True, exist_ok=True)
    data_size_kb = round(data_path.stat().st_size / 1024.0, 2)

    spark = build_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    try:
        df = spark.read.option("header", "true").option("inferSchema", "true").csv(str(data_path))
        row_count = df.count()

        scenarios = []

        # 1. Repartition counts with GroupBy aggregation (uncached)
        for p in [1, 2, 4, 8]:
            stats_res = benchmark(
                lambda parts=p: df.repartition(parts).groupBy("job", "education", "y").agg(F.avg("balance"), F.count("*")).collect()
            )
            scenarios.append({
                "scenario": f"repartition_{p}_groupby_uncached",
                "operation": "repartition + groupBy",
                "partitions": p,
                "cached": False,
                "rows": row_count,
                "data_size_kb": data_size_kb,
                "spark_version": spark.version,
                "os": platform.platform(),
                **stats_res,
            })

        # 2. Coalesce (from 8 -> 2) vs Repartition (to 2)
        df8 = df.repartition(8).cache()
        df8.count()
        coal_stats = benchmark(
            lambda: df8.coalesce(2).groupBy("job", "y").agg(F.count("*")).collect()
        )
        scenarios.append({
            "scenario": "coalesce_8_to_2_cached",
            "operation": "coalesce + groupBy",
            "partitions": 2,
            "cached": True,
            "rows": row_count,
            "data_size_kb": data_size_kb,
            "spark_version": spark.version,
            "os": platform.platform(),
            **coal_stats,
        })
        df8.unpersist()

        # 3. Cached vs Uncached (4 partitions, filter + groupBy)
        df4_cached = df.repartition(4).cache()
        df4_cached.count()
        cached_stats = benchmark(
            lambda: df4_cached.filter(F.col("age") >= 30).groupBy("marital", "y").agg(F.avg("balance"), F.count("*")).collect()
        )
        scenarios.append({
            "scenario": "repartition_4_filter_groupby_cached",
            "operation": "filter + groupBy",
            "partitions": 4,
            "cached": True,
            "rows": row_count,
            "data_size_kb": data_size_kb,
            "spark_version": spark.version,
            "os": platform.platform(),
            **cached_stats,
        })
        df4_cached.unpersist()

        uncached_stats = benchmark(
            lambda: df.repartition(4).filter(F.col("age") >= 30).groupBy("marital", "y").agg(F.avg("balance"), F.count("*")).collect()
        )
        scenarios.append({
            "scenario": "repartition_4_filter_groupby_uncached",
            "operation": "filter + groupBy",
            "partitions": 4,
            "cached": False,
            "rows": row_count,
            "data_size_kb": data_size_kb,
            "spark_version": spark.version,
            "os": platform.platform(),
            **uncached_stats,
        })

        res_df = pd.DataFrame(scenarios)
        out_csv = out_dir / "performance_comparison.csv"
        res_df.to_csv(out_csv, index=False)
        logger.info("Benchmark complete. Saved results to %s", out_csv)
        print(res_df[["scenario", "partitions", "cached", "median_sec", "min_sec", "max_sec"]].to_string(index=False))
        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
