# Databricks notebook source
# imports
from pyspark.sql.functions import max as spark_max
from pyspark.sql.functions import round, col

# COMMAND ----------

# get silver data
silver_df = spark.read.table("dow30.default.silver")

# COMMAND ----------

# latest date

most_recent_date = silver_df.agg(spark_max('date')).collect()[0][0]
latest_day_data = silver_df.filter(silver_df['date'] == most_recent_date)

# COMMAND ----------

# top 5 - create and save
top5 = latest_day_data.sort("percent_change", ascending=False).limit(5)

gold_top5 = top5.select(
    'date',
    'symbol',
    round('Close', 2).alias('Close'),
    round('price_change', 2).alias('price_change'),
    round('percent_change', 2).alias('percent_change')
)

gold_top5.write.mode('overwrite').option('overwriteSchema', 'true').saveAsTable("dow30.default.gold_top5")

# COMMAND ----------

# bottom 5 - create and save

bottom5 = latest_day_data.sort("percent_change", ascending=True).limit(5)

gold_bottom5 = bottom5.select(
    'date',
    'symbol',
    round('Close', 2).alias('Close'),
    round('price_change', 2).alias('price_change'),
    round('percent_change', 2).alias('percent_change')
)

gold_bottom5.write.mode('overwrite').option('overwriteSchema', 'true').saveAsTable("dow30.default.gold_bottom5")

# COMMAND ----------

# dow index closing prices
dow_index = silver_df.select('date',
                             round('Open', 2).alias('open'),
                             round('High', 2).alias('high'),
                             round('Low', 2).alias('low'),
                             round('adj_close', 2).alias('close'),
                             round('percent_change', 2).alias('percent_change'),
                             round('ma20', 2).alias('ma20')).filter(silver_df['symbol'] == '^DJI').orderBy(col('date').desc()).limit(30)

dow_index.write.mode('overwrite').option('overwriteSchema', 'true').saveAsTable('dow30.default.gold_dow_index')
