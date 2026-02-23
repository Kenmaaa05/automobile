# Databricks notebook source
bronze_df = spark.read \
    .option("inferSchema", "true") \
    .option("header","false") \
    .csv("/Volumes/workspace/default/autos/auto.csv")

# COMMAND ----------

display(bronze_df)

# COMMAND ----------

headers = ["symboling","normalized_losses","make","fuel-type","aspiration", "num_of_doors","body_style",
         "drive_wheels","engine_location","wheel_base", "length","width","height","curb_weight","engine_type",
         "num_of_cylinders", "engine_size","fuel_system","bore","stroke","compression_ratio","horsepower",
         "peak_rpm","city_mpg","highway_mpg","price"]

# COMMAND ----------

bronze_df = bronze_df.toDF(*headers)
display(bronze_df)

# COMMAND ----------

bronze_df.write.mode("overwrite").parquet("/Volumes/workspace/default/autos/bronze_autos")