"""
Official Part 5 Gap Completion: Data Parallelism Tasks.

Implements and verifies missing items from 'Efficient Data Handling through Data Parallelism.docx':
1. Top 5 age groups by housing/personal loan counts (note: bank.csv has binary loan flags, not dollar amounts)
2. Classification model training on partitioned train/test DataFrames
3. CPU and memory monitoring via psutil during processing and training
4. Concurrent task management & scheduling via ThreadPoolExecutor on Spark actions
"""

from __future__ import annotations

import sys
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import pandas as pd
import psutil

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from spark.scripts.spark_utils import build_local_spark_session
from pyspark.sql import functions as F
from pyspark.ml import Pipeline
from pyspark.ml.feature import Imputer, StringIndexer, OneHotEncoder, VectorAssembler, StandardScaler
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.evaluation import BinaryClassificationEvaluator


def sample_resources(stage: str, proc: psutil.Process, t_start: float) -> dict:
    return {
        "stage": stage,
        "elapsed_sec": round(time.perf_counter() - t_start, 3),
        "system_cpu_pct": psutil.cpu_percent(interval=0.1),
        "process_rss_mb": round(proc.memory_info().rss / (1024 * 1024), 2),
        "system_mem_pct": psutil.virtual_memory().percent,
    }


def main() -> int:
    out_dir = PROJECT_ROOT / "parallelism" / "outputs"
    out_dir.mkdir(parents=True, exist_ok=True)
    proc = psutil.Process()
    t0 = time.perf_counter()
    metrics_log = [sample_resources("startup", proc, t0)]

    spark = build_local_spark_session("OfficialParallelismTasks", master="local[*]", extra_configs={"spark.sql.shuffle.partitions": "4"})
    spark.sparkContext.setLogLevel("WARN")

    try:
        df = spark.read.option("header", "true").option("inferSchema", "true").csv(
            str(PROJECT_ROOT / "data" / "raw" / "bank.csv")
        ).repartition(4).cache()
        df.count()
        metrics_log.append(sample_resources("data_loaded_repartition_4", proc, t0))

        # 1. Top 5 age groups by loan counts (housing='yes' or loan='yes')
        df_ag = df.withColumn(
            "age_decade",
            F.concat((F.floor(F.col("age") / 10) * 10).cast("string"), F.lit("-"), (F.floor(F.col("age") / 10) * 10 + 9).cast("string")),
        )
        top5_age_loans = (
            df_ag.groupBy("age_decade")
            .agg(
                F.count("*").alias("total_clients"),
                F.sum(F.when((F.col("housing") == "yes") | (F.col("loan") == "yes"), 1).otherwise(0)).alias("clients_with_any_loan"),
                F.sum(F.when(F.col("housing") == "yes", 1).otherwise(0)).alias("housing_loans"),
                F.sum(F.when(F.col("loan") == "yes", 1).otherwise(0)).alias("personal_loans"),
            )
            .orderBy(F.desc("clients_with_any_loan"))
            .limit(5)
            .toPandas()
        )

        # 2. Concurrent parallel task scheduling (FAIR-like concurrent Spark actions via ThreadPoolExecutor)
        def task_job_avg():
            return df.groupBy("job").agg(F.round(F.avg("balance"), 2).alias("avg_bal")).count()

        def task_edu_sub():
            return df.groupBy("education", "y").count().count()

        with ThreadPoolExecutor(max_workers=2) as pool:
            f1 = pool.submit(task_job_avg)
            f2 = pool.submit(task_edu_sub)
            r1, r2 = f1.result(), f2.result()
        metrics_log.append(sample_resources("concurrent_tasks_done", proc, t0))

        # 3. Model training on partitioned train/test DataFrames (leakage-safe, no duration)
        df_ml = (
            df.drop("duration")
            .withColumn("was_previously_contacted", F.when(F.col("pdays") == -1, 0).otherwise(1))
            .withColumn("pdays_clean", F.when(F.col("pdays") == -1, 0).otherwise(F.col("pdays")))
            .withColumn("label", F.when(F.col("y") == "yes", 1.0).otherwise(0.0))
            .withColumn("row_id", F.monotonically_increasing_id())
        )
        train_df = df_ml.sampleBy("label", fractions={0.0: 0.8, 1.0: 0.8}, seed=42).repartition(4).cache()
        test_df = df_ml.join(train_df.select("row_id"), on="row_id", how="left_anti").repartition(2).cache()
        train_df.count()
        test_df.count()

        num_cols = ["age", "balance", "day", "campaign", "pdays_clean", "previous", "was_previously_contacted"]
        cat_cols = ["job", "marital", "education", "default", "housing", "loan", "contact", "month", "poutcome"]
        pipe = Pipeline(
            stages=[Imputer(inputCols=num_cols, outputCols=[f"{c}_imp" for c in num_cols], strategy="median")]
            + [StringIndexer(inputCol=c, outputCol=f"{c}_idx", handleInvalid="keep") for c in cat_cols]
            + [OneHotEncoder(inputCol=f"{c}_idx", outputCol=f"{c}_ohe", dropLast=True) for c in cat_cols]
            + [VectorAssembler(inputCols=[f"{c}_imp" for c in num_cols] + [f"{c}_ohe" for c in cat_cols], outputCol="raw_features", handleInvalid="keep")]
            + [StandardScaler(inputCol="raw_features", outputCol="features", withMean=True, withStd=True)]
            + [LogisticRegression(featuresCol="features", labelCol="label", maxIter=40, regParam=0.01)]
        )
        model = pipe.fit(train_df)
        auc_val = BinaryClassificationEvaluator(labelCol="label", metricName="areaUnderROC").evaluate(model.transform(test_df))
        metrics_log.append(sample_resources("partitioned_model_trained", proc, t0))

        mon_df = pd.DataFrame(metrics_log)
        mon_df.to_csv(out_dir / "resource_monitoring.csv", index=False)

        summary_txt = "\n\n".join([
            "1. Top 5 Age Groups by Loan Counts (binary housing/loan flags):\n" + top5_age_loans.to_string(index=False),
            f"2. Concurrent Spark Tasks Completed: job_groups={r1}, edu_groups={r2}",
            f"3. Partitioned Logistic Regression (4 train partitions, 2 test partitions) ROC-AUC: {auc_val:.4f}",
            "4. Resource Monitoring (psutil):\n" + mon_df.to_string(index=False),
        ])
        (out_dir / "official_parallelism_results.txt").write_text(summary_txt, encoding="utf-8")
        print(summary_txt)
        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
