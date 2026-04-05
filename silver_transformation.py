# Databricks notebook source
# MAGIC %md
# MAGIC ## Customers

# COMMAND ----------

df_cust = spark.read.table("pyspark_dbt.bronze.customers")
df_cust.show(5,truncate=False)

# COMMAND ----------

df_cust.select(['email']).show(5,truncate=False)

# COMMAND ----------

from pyspark.sql.functions import split, col

df_cust = df_cust.withColumn("domain",split(col("email"), "@")[1])
df_cust.select(['email','domain']).show(5,truncate=False)


# COMMAND ----------

df_cust.select(['phone_number']).show(5,truncate=False)

# COMMAND ----------

from pyspark.sql.functions import regexp_replace, col

df_cust = df_cust.withColumn("phone_number",regexp_replace(col("phone_number"), "[^0-9]", ""))
df_cust.select(['phone_number']).show(5,truncate=False)

# COMMAND ----------

from pyspark.sql.functions import concat_ws, col

df_cust = df_cust.withColumn("full_name",concat_ws(" ", col("first_name"), col("last_name")))

df_cust.select(['first_name','last_name','full_name']).show(5, truncate=False)


# COMMAND ----------

df_cust.printSchema()

# COMMAND ----------

## main

from utils.custom_utils import Transformations
df_cust_tf = Transformations().dedup(df_cust,['customer_id','email'],'last_updated_timestamp')
df_cust_tf.show(5,truncate=False)

# COMMAND ----------

