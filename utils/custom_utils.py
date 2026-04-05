from typing import List
from pyspark.sql import DataFrame
from pyspark.sql.window import Window
from pyspark.sql.functions import *


class Transformations:

    def dedup(self, df: DataFrame, dedup_cols: List[str], cdc: str):
        """
        Deduplicate records based on business keys and CDC column,
        then apply common customer transformations.

        Parameters:
        ----------
        df : DataFrame
            Input DataFrame

        dedup_cols : List[str]
            Columns used to identify duplicates

        cdc : str
            CDC column (typically timestamp) used to keep latest record

        Returns:
        -------
        DataFrame
            Deduplicated and transformed DataFrame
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
        df = df.withColumn(
            "domain",
            split(col("email"), "@")[1]
        )

        # Clean phone number (keep only digits)
        df = df.withColumn(
            "phone_number",
            regexp_replace(col("phone_number"), "[^0-9]", "")
        )

        # Create full name
        df = df.withColumn(
            "full_name",
            concat_ws(" ", col("first_name"), col("last_name"))
        )

        return df