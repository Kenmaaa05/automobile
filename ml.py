# Databricks notebook source
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.regression import LinearRegression
from pyspark.ml.evaluation import RegressionEvaluator

# COMMAND ----------

gold_path = "/Volumes/workspace/default/autos/gold_autos"

df = spark.read.parquet(gold_path)

df.printSchema()
df.show(5)

# COMMAND ----------

feature_cols = [
    "normalized_losses",
    "wheel_base",
    "engine_size",
    "bore",
    "stroke",
    "compression_ratio",
    "horsepower",
    "peak_rpm"
]

target_col = "price"

# COMMAND ----------

assembler = VectorAssembler(
    inputCols=feature_cols,
    outputCol="features"
)
ml_df = assembler.transform(df)
ml_df.select("features", target_col).show(5)

# COMMAND ----------

train_df, test_df = ml_df.randomSplit([0.75, 0.25], seed=5)

print("Train rows:", train_df.count())
print("Test rows:", test_df.count())

# COMMAND ----------

lr = LinearRegression(
    featuresCol="features",
    labelCol=target_col
)

model = lr.fit(train_df)

# COMMAND ----------

print("Coefficients:", model.coefficients)
print("Intercept:", model.intercept)

# COMMAND ----------

predictions = model.transform(test_df)

predictions.select(
    "price",
    "prediction"
).show(10)

# COMMAND ----------

evaluator = RegressionEvaluator(
    labelCol="price",
    predictionCol="prediction",
    metricName="mae"
)

rmse = evaluator.evaluate(predictions)

print("MAE:", rmse)

# COMMAND ----------

predictions.write.mode("overwrite") \
    .parquet("/Volumes/workspace/default/autos/predictions")

model.write().overwrite() \
    .save("/Volumes/workspace/default/autos/linear_regression_model")