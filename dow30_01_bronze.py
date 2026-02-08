# Databricks notebook source
# MAGIC %pip install yfinance

# COMMAND ----------

import yfinance as yf
from datetime import date, timedelta
import pandas as pd
from pyspark.sql.functions import current_timestamp, to_date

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

# find the most recent update in the bronze table

latest_bronze = spark.sql("SELECT MAX(date) AS max_date FROM dow30.default.bronze;").first()['max_date']

# COMMAND ----------

start = latest_bronze - timedelta(days= 3)

data = yf.download(tickers=dow_symbols,
                   start=start.isoformat(),
                   group_by="ticker",
                   auto_adjust=False)

# COMMAND ----------

records = []

for symbol in dow_symbols:
    if symbol in data.columns:
        df_symbol = data[symbol].reset_index()
        df_symbol["symbol"] = symbol
        records.append(df_symbol)

ydf = pd.concat(records, ignore_index = True)

ydf = spark.createDataFrame(ydf)

ydf = ydf.withColumn("ingestion_ts", current_timestamp()).\
    withColumn("date", to_date(ydf["Date"])).\
        dropDuplicates(["symbol", "date"]).\
        withColumnRenamed('Adj Close', 'adj_close')

# COMMAND ----------

ydf.createOrReplaceTempView("new_data")

# COMMAND ----------

# MAGIC %sql
# MAGIC MERGE INTO dow30.default.bronze AS b
# MAGIC USING new_data AS n
# MAGIC ON b.symbol = n.symbol AND b.date = n.date
# MAGIC WHEN MATCHED THEN UPDATE SET *
# MAGIC WHEN NOT MATCHED THEN INSERT *