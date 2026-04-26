# Databricks notebook source
# MAGIC %md
# MAGIC ## Customers

# COMMAND ----------

# MAGIC %reload_ext autoreload
# MAGIC %autoreload 2
# MAGIC spark.conf.set("spark.sql.session.timeZone", "Asia/Kolkata")
# MAGIC
# MAGIC df_cust = spark.read.table("pyspark_dbt.bronze.customers")
# MAGIC df_cust.show(5,truncate=False)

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
tf = Transformations(spark)
df_cust_tf = tf.dedup(df_cust,['customer_id','email'],'last_updated_timestamp')
df_cust_tf = tf.process_timestamp(df_cust_tf)
df_cust_tf.select(['first_name','last_name','process_timestamp']).show(5,truncate=False)

# COMMAND ----------

if spark.catalog.tableExists("pyspark_dbt.silver.customers"):

    tf.upsert(
        df_cust,
        "customers",
        ["customer_id", "email"],
        "last_updated_timestamp"
    )

else:
    df_cust.write.format("delta") \
        .mode("overwrite") \
        .saveAsTable("pyspark_dbt.silver.customers")

# COMMAND ----------

# MAGIC %sql
# MAGIC select count(*) from pyspark_dbt.silver.customers;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Drivers

# COMMAND ----------

df_driv = spark.read.table("pyspark_dbt.bronze.drivers")
df_driv.show(5,truncate=False)

# COMMAND ----------

df_driv_tf = tf.dedup(df_driv,['driver_id'],'last_updated_timestamp')
df_driv_tf = tf.process_timestamp(df_driv_tf)
df_driv_tf.select(['first_name','last_name','process_timestamp']).show(5,truncate=False)

# COMMAND ----------

if spark.catalog.tableExists("pyspark_dbt.silver.drivers"):

    tf.upsert(
        df_driv,
        "drivers",
        ["driver_id"],
        "last_updated_timestamp"
    )

else:
    df_driv.write.format("delta") \
        .mode("overwrite") \
        .saveAsTable("pyspark_dbt.silver.drivers")

# COMMAND ----------

# MAGIC %sql
# MAGIC select count(*) from pyspark_dbt.silver.drivers;

# COMMAND ----------

df = spark.read.table("pyspark_dbt.bronze.payments")
df.columns

# COMMAND ----------

# MAGIC %md
# MAGIC ## dynamic solution

# COMMAND ----------

## dynamic silver transformations
from utils.custom_utils import Transformations     

# Initialize transformation class once
tf = Transformations(spark)

# Entity configuration dictionary
# Each entity defines:
# - keys → Primary key columns for dedup & merge
# - cdc  → CDC column for incremental updates
entities = {
    "customers": {"keys": ["customer_id","email"], "cdc": "last_updated_timestamp"},
    "drivers": {"keys": ["driver_id"], "cdc": "last_updated_timestamp"},
    "locations": {"keys": ["location_id"], "cdc": "last_updated_timestamp"},
    "payments": {"keys": ["payment_id"], "cdc": "last_updated_timestamp"},
    "trips": {"keys": ["trip_id"], "cdc": "last_updated_timestamp"},
    "vehicles": {"keys": ["vehicle_id"], "cdc": "last_updated_timestamp"}
}

# Loop through each entity
for entity, config in entities.items():

    # Print section header for clarity
    print(f"Processing Entity: {entity}")
 

    # Read Bronze table
    print(f"Reading bronze table: pyspark_dbt.bronze.{entity}")
    df = spark.read.table(f"pyspark_dbt.bronze.{entity}")

    # Apply deduplication logic
    print("Applying deduplication...")
    df_tf = tf.dedup(df, config["keys"], config["cdc"])

    # Apply process timestamp transformation
    print("Applying process timestamp...")
    df_tf = tf.process_timestamp(df_tf)

    # Define silver table name
    silver_table = f"pyspark_dbt.silver.{entity}"

    # Check if silver table exists
    if spark.catalog.tableExists(silver_table):

        # Perform upsert if table already exists
        print(f"Silver table exists: {silver_table}")
        print("Performing UPSERT...")

        tf.upsert(
            df_tf,
            entity,
            config["keys"],
            config["cdc"]
        )

        print(f"Upsert completed for {entity}")

    else:

        # Create table if it does not exist
        print(f"Silver table does not exist: {silver_table}")
        print("Creating new Delta table...")

        df_tf.write.format("delta") \
            .mode("overwrite") \
            .saveAsTable(silver_table)

        print(f"Table created: {silver_table}")

    # Completion message
    print(f"Completed processing for {entity}")

# COMMAND ----------

# MAGIC %sql 
# MAGIC
# MAGIC show catalogs;
# MAGIC use catalog pyspark_dbt;
# MAGIC use schema silver;
# MAGIC show tables;
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %sql 
# MAGIC DROP SCHEMA  IF EXISTS pyspark_dbt.dbt_amahawar_silver CASCADE;
# MAGIC DROP SCHEMA IF EXISTS pyspark_dbt.default CASCADE;

# COMMAND ----------

# MAGIC %sql
# MAGIC select min(last_updated_timestamp) from trips;

# COMMAND ----------


