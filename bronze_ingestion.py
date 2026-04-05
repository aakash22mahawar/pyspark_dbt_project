# Databricks notebook source
# Read the CSV file into a DataFrame
#df = spark.read.csv("/Volumes/pyspark_dbt/source/source_data/customers/customers.csv", sep=",", header=True, inferSchema=True)
df = spark.read.format("csv").option("header", "true").option("inferSchema", "true").load("/Volumes/pyspark_dbt/source/source_data/customers/customers.csv")

df.show(5)

# COMMAND ----------

type(df)

# COMMAND ----------

df.printSchema()

# COMMAND ----------

customer_schema = df.schema
customer_schema

# COMMAND ----------

df.columns

# COMMAND ----------

df.select(['first_name','last_name']).show(5)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Spark Streaming

# COMMAND ----------

# static solution 
df = (
    spark.readStream
    .format("csv")
    .option("header", "true")
    .schema(customer_schema)
    .load("/Volumes/pyspark_dbt/source/source_data/customers/")
)

(
    df.writeStream
    .format("delta")
    .outputMode("append")
    .option("checkpointLocation", "/Volumes/pyspark_dbt/bronze/checkpoint/customers")
    .trigger(once=True)
    .toTable("pyspark_dbt.bronze.customers")
)


# COMMAND ----------

## dynamic solution
entities = ['customers','drivers','locations','payments','trips','vehicles']

for entity in entities:

    source_path = f"/Volumes/pyspark_dbt/source/source_data/{entity}"
    checkpoint_path = f"/Volumes/pyspark_dbt/bronze/checkpoint/{entity}"
    table_name = f"pyspark_dbt.bronze.{entity}"

    df_static = (
        spark.read
        .format("csv")
        .option("header", "true")
        .option("inferSchema", True)
        .load(source_path)
    )

    entity_schema = df_static.schema

    df_batch = (
        spark.readStream
        .format("csv")
        .option("header", "true")
        .schema(entity_schema)
        .load(source_path)
    )

    (
        df_batch.writeStream
        .format("delta")
        .outputMode("append")
        .option("checkpointLocation", checkpoint_path)
        .trigger(once=True)
        .toTable(table_name)
    )

# COMMAND ----------

