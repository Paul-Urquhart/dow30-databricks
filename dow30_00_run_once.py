# Databricks notebook source
# create a text widget called env with default value dev
dbutils.widgets.text("env", "dev")
env = dbutils.widgets.get("env")
print(f"Running in {env} environment")

# COMMAND ----------

if env == "prod":
    target_schema = "dow30.default"
else:
    target_schema = "dow30.dev"

# COMMAND ----------

# MAGIC %pip install yfinance

# COMMAND ----------

import yfinance as yf
from datetime import date, timedelta
import pandas as pd
from pyspark.sql.functions import current_timestamp, to_date, concat_ws, sha2, col, round

# COMMAND ----------

dow_symbols = ['AAPL',
 'AMGN',
 'AMZN',
 'AXP',
 'BA',
 'CAT',
 'CRM',
 'CSCO',
 'CVX',
 'DIS',
 'GS',
 'HD',
 'HON',
 'IBM',
 'JNJ',
 'JPM',
 'KO',
 'MCD',
 'MMM',
 'MRK',
 'MSFT',
 'NKE',
 'NVDA',
 'PG',
 'SHW',
 'TRV',
 'UNH',
 'V',
 'VZ',
 'WMT',
 '^DJI']

# COMMAND ----------

# get data
today = date.today()
start = today - timedelta(days= 90)


data = yf.download(tickers=dow_symbols,
                   start=start.isoformat(),
                   group_by="ticker",
                   auto_adjust=False)

# COMMAND ----------

# reshape data
records = []

for symbol in dow_symbols:
    if symbol in data.columns:
        df_symbol = data[symbol].reset_index()
        df_symbol["symbol"] = symbol
        records.append(df_symbol)

ydf = pd.concat(records, ignore_index = True)



# COMMAND ----------

# create the spark dataframe
ydf = ydf.rename(columns={'Adj Close': 'adj_close'})
ydf = spark.createDataFrame(ydf)

# COMMAND ----------

# create bronze dataframe
bronze_df = ydf.select(to_date("Date").alias('date'), "symbol", "Open", "High", "Low", "Close", "adj_close", "Volume")

# COMMAND ----------

# drop duplicates, add ingestion timestamp and row hash
bronze_df = bronze_df.dropDuplicates(["symbol", "date"]).\
    withColumn("ingestion_ts", current_timestamp()).\
    withColumn("row_hash", sha2(concat_ws("|", 
        round(col('Open'), 5).cast('string'), 
        round(col('High'), 5).cast('string'),
        round(col('Low'), 5).cast('string'),
        round(col('Close'), 5).cast('string'),
        round(col('adj_close'), 5).cast('string'),
        round(col('Volume'), 5).cast('string')
        ), 256))

# COMMAND ----------

bronze_df.write.format('delta').mode("overwrite").option('overwriteSchema', 'true').saveAsTable(f"{target_schema}.bronze")