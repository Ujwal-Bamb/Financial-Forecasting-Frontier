"""
Official Spark EDA Tasks (Part 2 Gap Completion).

Implements and verifies all official questions from 'Exploratory Data Analysis (EDA) with Spark.docx'
that were not explicitly covered in Exploratory_Data_Analysis_with_Apache_Spark.ipynb:
- Balance filtering (> 1000)
- Quarter extraction (Q1-Q4) from 'month'
- GroupBy job: avg balance & median age (percentile_approx)
- UDF age_group ('<30', '30-60', '>60')
- Top 3 professions with highest credit default rate ('default' == 'yes')
- String manipulation: job_marital concatenation & uppercase contact
- Bar plot of client count by job type + credit default proportion plot
- Exact correlation(age, balance)
- Contact method success rate
- Spark SQL CREATE TEMPORARY VIEW query
"""

from __future__ import annotations

import sys
from pathlib import Path
import matplotlib.pyplot as plt
import seaborn as sns

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from spark.scripts.spark_utils import build_local_spark_session
from pyspark.sql import functions as F
from pyspark.sql.types import StringType


def categorize_age(age: int) -> str:
    if age < 30:
        return "<30"
    if age <= 60:
        return "30-60"
    return ">60"


def main() -> int:
    spark = build_local_spark_session(
        "OfficialSparkEDATasks",
        master="local[2]",
        extra_configs={
            "spark.sql.execution.pythonUDF.arrow.enabled": "false",
            "spark.python.worker.connectionTimeout": "300",
        },
    )
    spark.sparkContext.setLogLevel("WARN")
    out_dir = PROJECT_ROOT / "spark" / "outputs"
    out_dir.mkdir(parents=True, exist_ok=True)
    report_lines = []

    try:
        df = spark.read.option("header", "true").option("inferSchema", "true").csv(
            str(PROJECT_ROOT / "data" / "raw" / "bank.csv")
        )
        df.cache()

        # 1. Filter balance > 1000
        bal_gt_1000 = df.filter(F.col("balance") > 1000).count()
        report_lines.append(f"1. Clients with balance > 1000: {bal_gt_1000} / {df.count()}")

        # 2. Quarter extraction from 'month' (all 12 months explicitly mapped)
        df_q = df.withColumn(
            "quarter",
            F.when(F.col("month").isin("jan", "feb", "mar"), "Q1")
            .when(F.col("month").isin("apr", "may", "jun"), "Q2")
            .when(F.col("month").isin("jul", "aug", "sep"), "Q3")
            .when(F.col("month").isin("oct", "nov", "dec"), "Q4")
            .otherwise("Unknown"),
        )
        q_pdf = df_q.groupBy("quarter").count().orderBy("quarter").toPandas()
        report_lines.append("2. Quarter Counts:\n" + q_pdf.to_string(index=False))

        # 3. GroupBy job: avg balance & median age
        job_stats = (
            df.groupBy("job")
            .agg(
                F.count("*").alias("count"),
                F.round(F.avg("balance"), 2).alias("avg_balance"),
                F.expr("percentile_approx(age, 0.5)").alias("median_age"),
            )
            .orderBy(F.desc("avg_balance"))
            .toPandas()
        )
        report_lines.append("3. Job Avg Balance & Median Age:\n" + job_stats.to_string(index=False))

        # 4. UDF age_group ('<30', '30-60', '>60')
        age_udf = F.udf(categorize_age, StringType())
        df_age = df_q.withColumn("age_group", age_udf(F.col("age"))).cache()
        ag_pdf = df_age.groupBy("age_group").count().orderBy("age_group").toPandas()
        report_lines.append("4. UDF age_group Counts:\n" + ag_pdf.to_string(index=False))

        # 5. Top 3 professions with highest credit default rate
        def_rate = (
            df.groupBy("job")
            .agg(
                F.count("*").alias("total"),
                F.sum(F.when(F.col("default") == "yes", 1).otherwise(0)).alias("defaults"),
            )
            .withColumn("default_rate_pct", F.round(F.col("defaults") * 100.0 / F.col("total"), 2))
            .orderBy(F.desc("default_rate_pct"))
            .limit(3)
            .toPandas()
        )
        report_lines.append("5. Top 3 Professions by Default Rate:\n" + def_rate.to_string(index=False))

        # 6. String manipulation: job_marital & uppercase contact
        df_str = df_age.withColumn("job_marital", F.concat_ws("_", F.col("job"), F.col("marital"))).withColumn(
            "contact_upper", F.upper(F.col("contact"))
        )
        str_sample = df_str.select("job", "marital", "job_marital", "contact", "contact_upper").limit(5).toPandas()
        report_lines.append("6. String Manipulation Sample:\n" + str_sample.to_string(index=False))

        # 7. Exact correlation(age, balance)
        corr_val = df.stat.corr("age", "balance")
        report_lines.append(f"7. Correlation(age, balance): {corr_val:.4f}")

        # 8. Credit default proportion & Contact method success rate
        def_prop = df.groupBy("default").count().withColumn("pct", F.round(F.col("count") * 100.0 / F.lit(df.count()), 2)).toPandas()
        report_lines.append("8a. Credit Default Proportion:\n" + def_prop.to_string(index=False))

        contact_rate = (
            df.groupBy("contact")
            .agg(
                F.count("*").alias("total"),
                F.sum(F.when(F.col("y") == "yes", 1).otherwise(0)).alias("subscribed"),
            )
            .withColumn("success_rate_pct", F.round(F.col("subscribed") * 100.0 / F.col("total"), 2))
            .orderBy(F.desc("success_rate_pct"))
            .toPandas()
        )
        report_lines.append("8b. Contact Method Success Rate:\n" + contact_rate.to_string(index=False))

        # 9. Spark SQL Temporary View
        df_str.createOrReplaceTempView("bank_eda_view")
        sql_res = spark.sql(
            """
            SELECT age_group, COUNT(*) AS clients, ROUND(AVG(balance), 2) AS avg_balance
            FROM bank_eda_view
            GROUP BY age_group
            ORDER BY avg_balance DESC
            """
        ).toPandas()
        report_lines.append("9. Spark SQL Avg Balance by age_group:\n" + sql_res.to_string(index=False))

        # 10. Plots: Count by job type & Credit default counts
        fig, axes = plt.subplots(1, 2, figsize=(13, 4.5))
        sns.barplot(data=job_stats.sort_values("count", ascending=False), y="job", x="count", hue="job", legend=False, ax=axes[0], palette="viridis")
        axes[0].set_title("Client Count by Job Type")
        sns.barplot(data=def_prop, x="default", y="count", hue="default", legend=False, ax=axes[1], palette="Set2")
        axes[1].set_title("Credit Default Distribution (yes vs no)")
        plt.tight_layout()
        plt.savefig(out_dir / "06_official_eda_charts.png", bbox_inches="tight")
        plt.close()

        result_text = "\n\n".join(report_lines)
        (out_dir / "eda_results.txt").write_text(result_text, encoding="utf-8")
        print(result_text)
        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
