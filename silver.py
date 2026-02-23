# Databricks notebook source
df_silver = spark.read.parquet("/Volumes/workspace/default/autos/bronze_autos/")
display(df_silver)

# COMMAND ----------

from pyspark.sql.functions import col, when, count
display(df_silver.select([count(when(col(c).isNull() , c)).alias(c) for c in df_silver.columns]
   ))

display(df_silver)

# COMMAND ----------

numeric_cols = [
    "normalized_losses","bore","stroke",
    "horsepower","peak_rpm","price"
]

# COMMAND ----------

from pyspark.sql.functions import col, expr, avg
from pyspark.sql.types import DoubleType
for c in numeric_cols:
    df_silver = df_silver.withColumn(
        c,
        expr(f"try_cast({c} as double)")
    )

# COMMAND ----------

df_silver.head()

# COMMAND ----------

for c in numeric_cols:
    mean_val = df_silver.select(avg(c)).first()[0]
    df_silver = df_silver.fillna({c: mean_val})

# COMMAND ----------

df_silver.write.mode("overwrite").parquet("/Volumes/workspace/default/autos/silver_autos")