from typing import List
from pyspark.sql import DataFrame
from pyspark.sql.window import Window
from pyspark.sql.functions import *
from delta.tables import DeltaTable


class Transformations:

    def __init__(self, spark):
        self.spark = spark

    def dedup(self, df: DataFrame, dedup_cols: List[str], cdc: str):
        """
        Deduplicate records based on business keys and CDC column,
        then apply common customer transformations.

        """

        # Create composite key using dedup columns
        df = df.withColumn(
            "dedupKey",
            concat(*[col(c) for c in dedup_cols])
        )

        # Apply row_number window function to identify latest records
        df = df.withColumn(
            "dedupCounts",
            row_number().over(
                Window.partitionBy("dedupKey").orderBy(col(cdc).desc())
            )
        )

        # Keep only latest record
        df = df.filter(col('dedupCounts') == 1)

        # Drop helper columns
        df = df.drop("dedupKey", "dedupCounts")

        # Extract email domain
        if "email" in df.columns:
            df = df.withColumn(
                "domain",
                split(col("email"), "@")[1]
            )

        # Clean phone number (keep only digits)
        if "phone_number" in df.columns:
            df = df.withColumn(
                "phone_number",
                regexp_replace(col("phone_number"), "[^0-9]", "")
            )

        # Create full name
        if "first_name" in df.columns:
            df = df.withColumn(
                "full_name",
                concat_ws(" ", col("first_name"), col("last_name"))
            )

        return df


    def process_timestamp(self, df: DataFrame):
        """
        Process timestamp column to extract date and time components. 
        """  

        df = df.withColumn(
            "process_timestamp",
            date_format(current_timestamp(), "dd-MM-yyyy hh:mm:ss a")
        )

        return df
    


    def upsert(self, df: DataFrame, table_name: str, key_cols: list, cdc: str):
        """
        Upsert records into Delta table.
        """

        merge_condition = " AND ".join([f"src.{i} = tgt.{i}" for i in key_cols])

        dlt_obj = DeltaTable.forName(
            self.spark,
            f"pyspark_dbt.silver.{table_name}"
        )

        (
            dlt_obj.alias("tgt")
            .merge(
                df.alias("src"),
                merge_condition
            )
            .whenMatchedUpdateAll(
                condition=f"src.{cdc} >= tgt.{cdc}"
            )
            .whenNotMatchedInsertAll()
            .execute()
        )

        return "Upsert records into Delta table"
   
