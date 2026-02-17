# Databricks notebook source
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DataType, TimestampType, FloatType
import pyspark.sql.functions as F

catalog_name = 'fraud_detection'

# COMMAND ----------

df_bronze = spark.table(f"{catalog_name}.bronze.brz_transactions")
display(df_bronze.limit(5))

# COMMAND ----------

df_bronze.printSchema()

# COMMAND ----------

df_silver = df_bronze.withColumn('location', F.trim(F.col('location')))

# COMMAND ----------

df_silver.select("payment_channel").distinct().show()

# COMMAND ----------

# Anomalies dictionary
anomalies = {
    "card": "CARD",
    "wire_transfer": "WIRE"
}

df_silver = df_silver.replace(anomalies, subset="payment_channel")
df_silver.select("payment_channel").distinct().show()


# COMMAND ----------

df_silver = df_silver.withColumn("transaction_id", F.regexp_replace(F.col("transaction_id"), "T", "").cast("Integer"))
display(df_silver.limit(10))

# COMMAND ----------

df_silver = df_silver.withColumn("date", F.to_date(F.col("timestamp"), "yyyy-MM-dd"))
df_silver = df_silver.drop("timestamp")
display(df_silver.limit(10))

# COMMAND ----------

df_silver = df_silver.withColumn("time_since_last_transaction",
    F.when(F.col("time_since_last_transaction").isNotNull(), F.abs(F.col("time_since_last_transaction")))
     .otherwise(F.lit(0)))
display(df_silver.limit(5))

# COMMAND ----------

df_silver = df_silver.withColumn("fraud_type",\
        F.when(F.col("fraud_type").isNotNull(), 1).otherwise(F.lit(0)).cast(IntegerType()))
display(df_silver.limit(5))

# COMMAND ----------

df_silver.printSchema()

# COMMAND ----------

df_silver = (df_silver
    .withColumn("amount", F.round(F.col("amount").cast("double"), 2))
    .withColumn("time_since_last_transaction", F.round(F.col("time_since_last_transaction").cast("double"), 2))
    .withColumn("spending_deviation_score", F.round(F.col("spending_deviation_score").cast("double"), 2))
    .withColumn("geo_anomaly_score", F.round(F.col("geo_anomaly_score").cast("double"), 2)))
    
display(df_silver.limit(5))

# COMMAND ----------

df_silver.write.format("delta") \
    .mode("overwrite") \
        .option("mergeSchema", "true") \
            .saveAsTable(f"{catalog_name}.silver.slv_transactions")