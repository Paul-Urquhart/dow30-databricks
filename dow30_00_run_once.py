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

today = date.today()
start = today - timedelta(days= 90)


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

ydf.write.mode("overwrite").option('overwriteSchema', 'true').saveAsTable("dow30.default.bronze")