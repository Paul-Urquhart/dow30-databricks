# Databricks notebook source
# create a text widget called env with default value dev
# dbutils.widgets.text("env", "dev")
# dbutils.widgets.remove("env")
env = dbutils.widgets.get("env")
print(f"Running in {env} environment")

# COMMAND ----------

if env == "prod":
    target_schema = "dow30.default"
else:
    target_schema = "dow30.dev"


print(f"Using schema: {target_schema}")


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

# find the most recent update in the bronze table

latest_bronze = spark.sql("SELECT MAX(date) AS max_date FROM dow30.default.bronze;").first()['max_date']

# COMMAND ----------

# get data
start = latest_bronze - timedelta(days= 3)  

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

bronze_df.createOrReplaceTempView("new_data")

# COMMAND ----------

# Merge new data to bronze table

spark.sql(f"""MERGE INTO {target_schema}.bronze AS b
USING new_data AS n
ON b.symbol = n.symbol AND b.date = n.date
WHEN MATCHED AND b.row_hash <> n.row_hash THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
""")