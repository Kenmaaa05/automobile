# Databricks notebook source
gold_df = spark.read.parquet("/Volumes/workspace/default/autos/silver_autos")
display(gold_df)

# COMMAND ----------

from pyspark.sql.functions import col, when, count
display(gold_df.select([count(when(col(c).isNull() , c)).alias(c) for c in gold_df.columns]
   ))

display(gold_df)

# COMMAND ----------

from pyspark.sql.functions import col

# Assuming you have a DataFrame named 'df' with a column named 'my_column'

# 1. Group by the target column
grouped_df = gold_df.groupBy("num_of_doors")

# 2. Count the occurrences in each group
counts_df = grouped_df.count()

# 3. (Optional) Order the results by count for clarity
counts_df = counts_df.orderBy(col("count").desc())

# 4. Show the results
counts_df.show()

# COMMAND ----------

gold_df.write.mode("overwrite").parquet("/Volumes/workspace/default/autos/gold_autos")

# COMMAND ----------

spark.read.parquet(
    "/Volumes/workspace/default/autos/gold_autos"
).write.mode("overwrite").saveAsTable("workspace.default.gold_autos")