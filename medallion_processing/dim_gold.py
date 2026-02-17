# Databricks notebook source
import pyspark.sql.functions as F
from pyspark.sql.types import StringType, IntegerType, DateType, TimestampType, FloatType
from pyspark.sql import Row

catalog_name = 'fraud_detection'

# COMMAND ----------

df_silver = spark.table(f"{catalog_name}.silver.slv_transactions")
display(df_silver.limit(5))

# COMMAND ----------

# Add date id using date by removing hyphen
df_gold = df_silver.withColumn("date_id", F.date_format(F.col("date"), "yyyyMMdd").cast("int"))

# Add month name (e.g., 'January', 'February', etc.)
df_gold = df_gold.withColumn("month_name", F.date_format(F.col("date"), "MMMM"))

display(df_gold.limit(10))

# COMMAND ----------

# Add day name using date
df_gold = df_gold.withColumn("day_name", F.date_format(F.col("date"), "EEEE"))
display(df_gold.limit(5))

# COMMAND ----------

df_gold = df_gold.withColumn("is_weekend",
    F.when(F.col("day_name").isin("Saturday", "Sunday"), 1).otherwise(0))
display(df_gold.limit(5))

# COMMAND ----------

desired_columns_order = ['transaction_id','date','date_id','month_name','day_name','is_weekend','sender_account','receiver_account','amount','transaction_type','merchant_category','location','device_used','is_fraud','velocity_score','geo_anomaly_score','payment_channel','_source_file','ingested_at']

df_gold = df_gold.select(desired_columns_order)
display(df_gold.limit(15))

# COMMAND ----------

df_gold.write.format("delta") \
    .mode("overwrite") \
    .option("mergeSchema", "true") \
    .saveAsTable(f"{catalog_name}.gold.gld_transactions")

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC DESCRIBE EXTENDED fraud_detection.gold.gld_dim_date;