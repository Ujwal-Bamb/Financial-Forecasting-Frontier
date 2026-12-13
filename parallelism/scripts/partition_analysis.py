"""
Spark Data Partitioning & Execution Plan Analysis.

Demonstrates initial partitions, repartition(), coalesce(), partition-level
record distribution via spark_partition_id(), cache()/unpersist(), and
physical execution plans (explain()) on data/raw/bank.csv.
"""

from __future__ import annotations

import logging
import os
import sys
from pathlib import Path
import pandas as pd

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from spark.scripts.spark_utils import configure_spark_env, build_local_spark_session

configure_spark_env()
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("partition_analysis")


def build_spark_session() -> SparkSession:
    return build_local_spark_session(
        "BankingPartitionAnalysis",
        master="local[*]",
        extra_configs={"spark.sql.shuffle.partitions": "4"},
    )


def get_partition_counts(df: DataFrame, label: str) -> list[dict]:
    rows = (
        df.withColumn("partition_id", F.spark_partition_id())
        .groupBy("partition_id")
        .count()
        .orderBy("partition_id")
        .collect()
    )
    num_parts = df.rdd.getNumPartitions()
    logger.info("%s -> numPartitions=%d | per-partition=%s", label, num_parts, [(r["partition_id"], r["count"]) for r in rows])
    return [{"scenario": label, "num_partitions": num_parts, "partition_id": int(r["partition_id"]), "record_count": int(r["count"])} for r in rows]


def main() -> int:
    project_root = Path(__file__).resolve().parents[2]
    data_path = project_root / "data" / "raw" / "bank.csv"
    out_dir = project_root / "parallelism" / "outputs"
    out_dir.mkdir(parents=True, exist_ok=True)

    spark = build_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    try:
        df = spark.read.option("header", "true").option("inferSchema", "true").csv(str(data_path))

        all_records = []
        all_records.extend(get_partition_counts(df, "initial_csv_read"))

        df_rep4 = df.repartition(4)
        all_records.extend(get_partition_counts(df_rep4, "repartition_4"))

        df_rep8 = df.repartition(8)
        all_records.extend(get_partition_counts(df_rep8, "repartition_8"))

        df_coal2 = df_rep8.coalesce(2)
        all_records.extend(get_partition_counts(df_coal2, "coalesce_8_to_2"))

        pd.DataFrame(all_records).to_csv(out_dir / "partition_distribution.csv", index=False)

        # Demonstrate cache() -> transform -> unpersist()
        df_rep4.cache()
        cached_count = df_rep4.count()
        agg = (
            df_rep4.groupBy("job", "y")
            .agg(F.count("*").alias("customers"), F.round(F.avg("balance"), 2).alias("avg_balance"))
            .orderBy(F.desc("customers"))
        )
        plan_str = agg._jdf.queryExecution().toString()
        (out_dir / "physical_plan.txt").write_text(plan_str, encoding="utf-8")
        logger.info("Cached count=%d | Saved physical execution plan to %s", cached_count, out_dir / "physical_plan.txt")
        agg.show(10, truncate=False)
        df_rep4.unpersist()

        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
