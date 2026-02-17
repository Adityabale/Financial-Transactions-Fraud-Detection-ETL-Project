# Databricks notebook source
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DataType, TimestampType, FloatType
import pyspark.sql.functions as F

# COMMAND ----------

catalog_name = 'fraud_detection'

# Define schema for the data file
transaction_schema = StructType([
  StructField('transaction_id', StringType(), False),
  StructField('timestamp', TimestampType(), False),
  StructField('sender_account', StringType(), False),
  StructField('receiver_account', StringType(), False),
  StructField('amount', FloatType(), False),
  StructField('transaction_type', StringType(), True),
  StructField('merchant_category', StringType(), True),
  StructField('location', StringType(), True),
  StructField('device_used', StringType(), True),
  StructField('is_fraud', StringType(), True),
  StructField('fraud_type', StringType(), True),
  StructField('time_since_last_transaction', FloatType(), True),
  StructField('spending_deviation_score', FloatType(), True),
  StructField('velocity_score', IntegerType(), True),
  StructField('geo_anomaly_score', FloatType(), True),
  StructField('payment_channel', StringType(), True),
  StructField('ip_address', StringType(), False),
  StructField('device_hash', StringType(), False)
])

# COMMAND ----------

raw_data_path = '/Volumes/fraud_detection/source_data/raw/*.csv'

# COMMAND ----------

df = spark.read.option("header","true").option("delimiter", ",").schema(transaction_schema).csv(raw_data_path)

df = df.withColumn("_source_file", F.col("_metadata.file_path")) \
    .withColumn("ingested_at", F.current_timestamp())

display(df.limit(5))

# COMMAND ----------

df.count()

# COMMAND ----------

df.write.format("delta") \
    .mode("overwrite") \
        .option("mergeSchema", "true") \
            .saveAsTable(f"{catalog_name}.bronze.brz_transactions")