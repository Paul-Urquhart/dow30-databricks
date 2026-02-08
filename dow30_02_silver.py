# Databricks notebook source
# imports
from pyspark.sql import Window
from pyspark.sql.functions import col, lag, avg, when, row_number
from datetime import date, timedelta

# COMMAND ----------

start_date = date.today() - timedelta(days=90)
start_date

# COMMAND ----------

# retrieve the bronze data and deduplicate

query_string = f"""
WITH latest_month AS (
  SELECT * FROM dow30.default.bronze
  WHERE date >= DATE('{start_date}')
)
SELECT date, symbol, Open, High, Low, Close, adj_close, Volume, ingestion_ts
FROM (
  SELECT *,
    ROW_NUMBER() OVER (
      PARTITION BY date, symbol
      ORDER BY ingestion_ts DESC
    ) AS rn
  FROM latest_month
)
WHERE rn = 1
"""

bronze_deduplicated = spark.sql(query_string)

# COMMAND ----------

bronze_sorted = bronze_deduplicated.sort('date', 'symbol')


# COMMAND ----------

# calculate daily price and percentage changes

window_spec = Window.partitionBy('symbol').orderBy('date')
price_diff = bronze_sorted.withColumn('prev_close', lag('Close').over(window_spec))
price_diff = price_diff.withColumn('price_change', col('Close') - col('prev_close'))
price_diff = price_diff.withColumn('percent_change', col('price_change') / col('prev_close') * 100)

# COMMAND ----------

# DBTITLE 1,Untitled
ma20 = price_diff.withColumn(
    'ma20_raw',
    avg('Close').over(
        Window.partitionBy('symbol').orderBy('date').rowsBetween(-19, 0)
    )
)

# COMMAND ----------

ma20 = ma20.withColumn('ma20', when(row_number().over(window_spec) >= 20, col('ma20_raw')))

# COMMAND ----------

# drop invalid rows with null values (the oldest row for each symbol) and drop ingestion timespamp column

silver = ma20.dropna().drop('ingestion_ts')

# COMMAND ----------

# save to silver table

silver.write.mode('overwrite').option('overwriteSchema', 'true').saveAsTable('dow30.default.silver')