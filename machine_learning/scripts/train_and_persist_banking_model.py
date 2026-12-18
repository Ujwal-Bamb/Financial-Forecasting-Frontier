import json
import os
import sys
from pathlib import Path

# Reproduce the leakage-safe Logistic Regression tuning workflow from
# machine_learning/notebooks/Predictive_Modeling_for_Banking_Trends.ipynb (cells 3, 5, 14, 20).

os.environ["SPARK_LOCAL_IP"] = "127.0.0.1"
os.environ["SPARK_LOCAL_HOSTNAME"] = "localhost"

from pyspark.sql import SparkSession, functions as F
from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.feature import (
    Imputer, StringIndexer, OneHotEncoder, VectorAssembler, StandardScaler
)
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.tuning import CrossValidator, ParamGridBuilder

PROJECT_ROOT = Path("/workspace")
RAW_CSV = PROJECT_ROOT / "data" / "raw" / "bank.csv"
MODEL_DIR = PROJECT_ROOT / "machine_learning" / "models" / "final_banking_model"
MODEL_PATH = MODEL_DIR / "spark_pipeline_model"
METADATA_PATH = MODEL_DIR / "model_metadata.json"

if not RAW_CSV.is_file():
    raise FileNotFoundError(f"Dataset not found: {RAW_CSV}")
if not METADATA_PATH.is_file():
    raise FileNotFoundError(f"Model metadata not found: {METADATA_PATH}")

MODEL_DIR.mkdir(parents=True, exist_ok=True)

spark = (
    SparkSession.builder
    .appName("BankingMLLinuxPersistence")
    .master("local[*]")
    .config("spark.driver.host", "127.0.0.1")
    .config("spark.driver.bindAddress", "0.0.0.0")
    .config("spark.hadoop.io.native.lib.available", "false")
    .config("spark.ui.enabled", "false")
    .config("spark.sql.shuffle.partitions", "2")
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

try:
    print(f"Spark version: {spark.version}")
    print(f"Python version: {sys.version.split()[0]}")
    print(f"Dataset: {RAW_CSV}")

    raw_df = (
        spark.read.option("header", "true")
        .option("inferSchema", "true")
        .csv(str(RAW_CSV))
    )
    row_count = raw_df.count()
    print(f"Raw dataset: {row_count} rows x {len(raw_df.columns)} columns")

    str_cols = [
        "job", "marital", "education", "default", "housing",
        "loan", "contact", "month", "poutcome", "y"
    ]
    df = raw_df
    for c in str_cols:
        df = df.withColumn(c, F.lower(F.trim(F.col(c).cast("string"))))

    df = (
        df.drop("duration")
        .withColumn(
            "was_previously_contacted",
            F.when(F.col("pdays") == -1, 0).otherwise(1)
        )
        .withColumn(
            "pdays_clean",
            F.when(F.col("pdays") == -1, 0).otherwise(F.col("pdays"))
        )
        .withColumn("label", F.when(F.col("y") == "yes", 1.0).otherwise(0.0))
        .withColumn("row_id", F.monotonically_increasing_id())
    ).cache()

    print(f"Leakage-safe rows: {df.count()}")
    if "duration" in df.columns:
        raise RuntimeError("Leakage check failed: duration remains in model data")

    train_df = df.sampleBy(
        "label", fractions={0.0: 0.8, 1.0: 0.8}, seed=42
    )
    test_df = df.join(
        train_df.select("row_id"), on="row_id", how="left_anti"
    )

    counts = {
        float(r["label"]): int(r["count"])
        for r in train_df.groupBy("label").count().collect()
    }
    if 0.0 not in counts or 1.0 not in counts:
        raise RuntimeError(f"Training split is missing a class: {counts}")

    n_tot = counts[0.0] + counts[1.0]
    w0 = n_tot / (2.0 * counts[0.0])
    w1 = n_tot / (2.0 * counts[1.0])

    train_weighted = train_df.withColumn(
        "classWeight",
        F.when(F.col("label") == 1.0, F.lit(w1)).otherwise(F.lit(w0))
    ).cache()
    test_eval_df = test_df.withColumn("classWeight", F.lit(1.0)).cache()

    train_count = train_weighted.count()
    test_count = test_eval_df.count()
    print(
        f"Train={train_count} | Test={test_count} | "
        f"Class weights: w0={w0:.10f}, w1={w1:.10f}"
    )

    NUM_COLS = [
        "age", "balance", "day", "campaign", "pdays_clean",
        "previous", "was_previously_contacted"
    ]
    CAT_COLS = [
        "job", "marital", "education", "default", "housing",
        "loan", "contact", "month", "poutcome"
    ]

    imputer = Imputer(
        inputCols=NUM_COLS,
        outputCols=[f"{c}_imp" for c in NUM_COLS],
        strategy="median"
    )
    indexers = [
        StringIndexer(
            inputCol=c, outputCol=f"{c}_idx", handleInvalid="keep"
        )
        for c in CAT_COLS
    ]
    encoders = [
        OneHotEncoder(
            inputCol=f"{c}_idx", outputCol=f"{c}_ohe", dropLast=True
        )
        for c in CAT_COLS
    ]
    assembler = VectorAssembler(
        inputCols=[f"{c}_imp" for c in NUM_COLS]
        + [f"{c}_ohe" for c in CAT_COLS],
        outputCol="raw_features",
        handleInvalid="keep"
    )
    scaler = StandardScaler(
        inputCol="raw_features",
        outputCol="features",
        withMean=True,
        withStd=True
    )
    prep_stages = [imputer] + indexers + encoders + [assembler, scaler]

    evaluator = BinaryClassificationEvaluator(
        labelCol="label",
        rawPredictionCol="rawPrediction",
        metricName="areaUnderROC"
    )
    lr = LogisticRegression(
        featuresCol="features",
        labelCol="label",
        weightCol="classWeight",
        maxIter=60
    )
    grid = (
        ParamGridBuilder()
        .addGrid(lr.regParam, [0.01, 0.1])
        .addGrid(lr.elasticNetParam, [0.0, 0.5])
        .build()
    )

    cv = CrossValidator(
        estimator=Pipeline(stages=prep_stages + [lr]),
        estimatorParamMaps=grid,
        evaluator=evaluator,
        numFolds=3,
        seed=42,
        parallelism=1
    )

    print("Fitting 3-fold Logistic Regression CV (4 parameter combinations)...")
    cv_model = cv.fit(train_weighted)
    best_model = cv_model.bestModel

    if not isinstance(best_model, PipelineModel):
        raise TypeError(
            f"Expected PipelineModel, got {type(best_model).__name__}"
        )

    best_lr = best_model.stages[-1]
    best_reg = float(best_lr.getOrDefault(best_lr.regParam))
    best_elastic = float(best_lr.getOrDefault(best_lr.elasticNetParam))
    best_cv_auc = float(max(cv_model.avgMetrics))

    print(f"Best regParam: {best_reg}")
    print(f"Best elasticNetParam: {best_elastic}")
    print(f"Best mean CV ROC-AUC: {best_cv_auc:.6f}")

    # Save the fitted PipelineModel, including fitted preprocessing stages.
    print(f"Saving fitted pipeline to: {MODEL_PATH}")
    best_model.write().overwrite().save(str(MODEL_PATH))

    # Same-process reload is an initial persistence check only.
    reloaded = PipelineModel.load(str(MODEL_PATH))
    print(f"Same-process reload succeeded: {len(reloaded.stages)} stages")

    # Confirm the reloaded pipeline can score the notebook's example customer.
    new_customer = [{
        "age": 58, "job": "retired", "marital": "married",
        "education": "tertiary", "default": "no", "balance": 2850,
        "housing": "no", "loan": "no", "contact": "cellular",
        "day": 15, "month": "oct", "campaign": 1, "pdays": 90,
        "previous": 1, "poutcome": "success",
        "was_previously_contacted": 1, "pdays_clean": 90
    }]
    customer_df = spark.createDataFrame(new_customer)
    prediction = (
        reloaded.transform(customer_df)
        .select("prediction", "probability")
        .first()
    )
    print(
        "Reloaded pipeline example prediction: "
        f"{'yes' if float(prediction['prediction']) == 1.0 else 'no'} | "
        f"P(no)={float(prediction['probability'][0]):.6f} | "
        f"P(yes)={float(prediction['probability'][1]):.6f}"
    )

    metadata = json.loads(METADATA_PATH.read_text(encoding="utf-8"))
    metadata.update({
        "spark_version": spark.version,
        "spark_save_status": "SAVED_SPARK_PIPELINE",
        "spark_load_status": f"LOADED_OK (stages={len(reloaded.stages)})",
        "selected_model": "Logistic Regression (Tuned)",
        "best_regParam": best_reg,
        "best_elasticNetParam": best_elastic,
        "best_mean_cv_roc_auc": best_cv_auc,
        "training_rows": train_count,
        "test_rows": test_count,
        "class_weights": {"0.0": w0, "1.0": w1},
        "leakage_safe": True,
        "excluded_features": ["duration"]
    })
    METADATA_PATH.write_text(
        json.dumps(metadata, indent=2), encoding="utf-8"
    )
    print("Metadata updated after successful save and reload.")
    print("TRAIN_AND_SAVE_STATUS: SUCCESS")

finally:
    spark.stop()
    print("SparkSession stopped.")
