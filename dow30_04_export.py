# Databricks notebook source
import shutil
import glob

# COMMAND ----------

gold_index = spark.read.table("dow30.default.gold_dow_index")
gold_top5 = spark.read.table("dow30.default.gold_top5")
gold_bottom5 = spark.read.table("dow30.default.gold_bottom5")

# COMMAND ----------

# DBTITLE 1,Cell 4
gold_index.coalesce(1) \
    .write \
    .format("csv") \
    .option("header", "true") \
    .mode("overwrite") \
    .save("/Volumes/dow30/default/export/gold_index_file.csv")


# COMMAND ----------

gold_top5.coalesce(1) \
    .write \
    .format("csv") \
    .option("header", "true") \
    .mode("overwrite") \
    .save("/Volumes/dow30/default/export/gold_top5_file.csv")

# COMMAND ----------

gold_bottom5.coalesce(1) \
    .write \
    .format("csv") \
    .option("header", "true") \
    .mode("overwrite") \
    .save("/Volumes/dow30/default/export/gold_bottom5_file.csv")

# COMMAND ----------

src = glob.glob('/Volumes/dow30/default/export/gold_index_file.csv/part-*.csv')[0]
dst = '/Volumes/dow30/default/export/gold_index.csv'
shutil.move(src, dst)


# COMMAND ----------

src = glob.glob('/Volumes/dow30/default/export/gold_top5_file.csv/part-*.csv')[0]
dst = '/Volumes/dow30/default/export/gold_top5.csv'
shutil.move(src, dst)

# COMMAND ----------

src = glob.glob('/Volumes/dow30/default/export/gold_bottom5_file.csv/part-*.csv')[0]
dst = '/Volumes/dow30/default/export/gold_bottom5.csv'
shutil.move(src, dst)