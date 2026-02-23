# Databricks notebook source
data = [
    (1, 'Alice', 'Electronics', 1200),
    (2, 'Bob', 'Clothing', 800),
    (3, 'Charlie', 'Grocery', 1500),
    (4, 'David', 'Electronics', 1800),
    (5, 'Eve', 'Clothing', 900),
    (6, 'Frank', 'Electronics', 2000),
    (7, 'Grace', 'Grocery', 1000),
    (8, 'Hannah', 'Electronics', 2200),
    (9, 'Ivan', 'Grocery', 400)  
]

columns = ["cust_id","cust_name","category","amount"]

# COMMAND ----------

df = spark.createDataFrame(data,columns)
df.show()

# COMMAND ----------

df.select("amount","cust_id").show()

# COMMAND ----------

df.where("amount > 800").show()

# COMMAND ----------

# DBTITLE 1,Untitled
df.where("category = 'Electronics'").show()


# COMMAND ----------

from pyspark.sql.functions import col
df.withColumn("amount_with_tax", col("amount")*1.1).show()

# COMMAND ----------

from pyspark.sql.functions import sum

df.groupby("category")\
    .agg(sum("amount").alias("total_sales"))\
    .show()

# COMMAND ----------

df.orderBy(df.amount.desc()).show()

# COMMAND ----------

category_data = [
    ("Electronics", "High Margin"),
    ("Clothing", "Low Margin"),
    ("Grocery", "Medium Margin")
]

category_df = spark.createDataFrame(category_data, ["category", "margin"])
df.join(category_df, on="category", how="left").show()
category_df.show()

# COMMAND ----------

df.show()

# COMMAND ----------

# DBTITLE 1,Cell 11
df = df.withColumn("added_column", col("amount")*10)
df.show()

# COMMAND ----------

# DBTITLE 1,Untitled
df.describe()

# COMMAND ----------

df.drop("added_column").show()

# COMMAND ----------

df.filter(col("amount") > 1000).show()
df.where(col("amount") > 1000).show()

# COMMAND ----------

