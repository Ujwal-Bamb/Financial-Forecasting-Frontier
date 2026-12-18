from pathlib import Path
from pyspark.sql import SparkSession
from pyspark.ml import PipelineModel

MODEL_PATH = Path("/workspace/machine_learning/models/final_banking_model/spark_pipeline_model")

spark = (
    SparkSession.builder
    .appName("BankingMLIndependentVerification")
    .master("local[*]")
    .config("spark.driver.host", "127.0.0.1")
    .config("spark.driver.bindAddress", "0.0.0.0")
    .config("spark.ui.enabled", "false")
    .config("spark.hadoop.hadoop.native.lib", "false")
    .getOrCreate()
)

try:
    model = PipelineModel.load(str(MODEL_PATH))
    print("INDEPENDENT_LOAD_STATUS: SUCCESS")
    print("PIPELINE_STAGE_COUNT:", len(model.stages))

    customer = [{
        "age": 58, "job": "retired", "marital": "married",
        "education": "tertiary", "default": "no", "balance": 2850,
        "housing": "no", "loan": "no", "contact": "cellular",
        "day": 15, "month": "oct", "campaign": 1, "pdays": 90,
        "previous": 1, "poutcome": "success",
        "was_previously_contacted": 1, "pdays_clean": 90
    }]

    result = model.transform(spark.createDataFrame(customer)).select(
        "prediction", "probability"
    ).first()

    print("PREDICTION:", "yes" if int(result["prediction"]) == 1 else "no")
    print("INDEPENDENT_PREDICTION_STATUS: SUCCESS")

finally:
    spark.stop()
