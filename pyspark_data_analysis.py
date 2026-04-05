# Databricks notebook source
# MAGIC %md
# MAGIC ## PySpark ##

# COMMAND ----------

spark

# COMMAND ----------

dp = spark.read.csv(r"C:\Users\Akash\Downloads\pyspark.csv",sep=",",multiLine=True,header=True,inferSchema=True)
dp.show()

# COMMAND ----------

type(dp)

# COMMAND ----------

dp.printSchema()

# COMMAND ----------

dp.columns

# COMMAND ----------

dp.select(['name','age']).show()

# COMMAND ----------

dp.describe().show()

# COMMAND ----------

## add column
dp.withColumn('new_age',dp['age']+5).show()

# COMMAND ----------

## drop column
dp.drop('new_age').show()

# COMMAND ----------

## rename column
dp.withColumnRenamed('age','new_age').show()

# COMMAND ----------

dp.dropna().show()

# COMMAND ----------

#threshold
dp.dropna('any',thresh=3).show()

# COMMAND ----------

#subset
dp.dropna(subset=['experience ']).show()

# COMMAND ----------

## deal with missing data
dp.fillna(0,subset=['age']).show()

# COMMAND ----------

from pyspark.ml.feature import Imputer
imputer = Imputer(inputCols=['age'],outputCols=['age_imputed'],strategy='mean')
imputer.fit(dp).transform(dp).show()


# COMMAND ----------

## filter
dp.filter('salary>50000').show()

# COMMAND ----------

dp.filter('salary>50000').select('name','age').show()

# COMMAND ----------

dp.filter(~(dp['salary']>=50000)).select('name','age','salary').show()

# COMMAND ----------

## aggregation
dp.groupBy('name').mean('salary').show()

# COMMAND ----------

## spark-sql ##
dp.createOrReplaceTempView("dp")
spark.sql("""select name,age from dp where age is not null""").show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## ydata_profiling ##

# COMMAND ----------

import numpy as np
import pandas as pd
from ydata_profiling import ProfileReport

df = pd.read_csv(r"C:\Users\Akash\Downloads\deliverable.csv")
df.head()

# COMMAND ----------

profile =ProfileReport(df, title="Profiling Report", explorative=True)
profile

# COMMAND ----------

dp = spark.read.csv(r"C:\Users\Akash\Downloads\deliverable.csv",header=True,inferSchema=True)
dp.show()

# COMMAND ----------

dp.printSchema()

# COMMAND ----------

dp.dtypes

# COMMAND ----------

dp1 = dp.select(['first_name','last_name','linkedin_url'])

# COMMAND ----------

dp1.show()

# COMMAND ----------

type(dp1)

# COMMAND ----------



# COMMAND ----------

from ydata_profiling import ProfileReport
profile =ProfileReport(dp1.toPandas(), title="Profiling Report", explorative=True)
profile

# COMMAND ----------

# MAGIC %md
# MAGIC ## Greate Expectations ##

# COMMAND ----------

import great_expectations as gx


# Set up
context = gx.get_context()

# Connect to data
validator = context.sources.pandas_default.read_csv(r"C:\Users\Akash\Downloads\deliverable.csv")

# Define expectations for the dataset
expectations = [
    validator.expect_column_values_to_be_unique('linkedin_url'),
    validator.expect_column_values_to_not_be_null('first_name')
]

# Validate data
checkpoint = gx.checkpoint.SimpleCheckpoint(
    name="my_quickstart_checkpoint",
    data_context=context,
    validator=validator,
)

checkpoint_result = checkpoint.run()


# COMMAND ----------

checkpoint_result

# COMMAND ----------

context

# COMMAND ----------

type(checkpoint_result)

# COMMAND ----------

import pyarrow.parquet as pq
import pandas as pd
from tqdm import tqdm
tqdm.pandas()
#table = pq.read_table(r"C:\Users\Akash\Downloads\flightmonth200801-230131-194026\flightmonth=200801\par1.parquet")
pd.set_option('display.max_columns', 56)
pd.set_option('display.max_rows', 50)

# COMMAND ----------

df = table.to_pandas()
df.head()

# COMMAND ----------

df['date'] = df[['Year','Month','DayofMonth']].progress_apply(lambda x : str(x[0])+'-'+ str(x[1])+'-'+ str(x[2]),axis =1)

# COMMAND ----------

df.groupby(['date','IsArrDelayed','IsDepDelayed'],as_index=True)['date'].count()

# COMMAND ----------

keys_to_extract = ['b', 'c']
res1 = dict(filter(lambda item: item[0] in keys_to_extract, dic.items()))
res1

# COMMAND ----------

