# Databricks notebook source
# MAGIC %sql
# MAGIC
# MAGIC CREATE CATALOG IF NOT EXISTS fraud_detection;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC USE CATALOG fraud_detection;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE SCHEMA IF NOT EXISTS fraud_detection.bronze;
# MAGIC CREATE SCHEMA IF NOT EXISTS fraud_detection.silver;
# MAGIC CREATE SCHEMA IF NOT EXISTS fraud_detection.gold;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SHOW DATABASES FROM fraud_detection;

# COMMAND ----------

# %sql

# DROP CATALOG IF EXISTS fraud_detection CASCADE;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC DROP SCHEMA fraud_detection.source_data;

# COMMAND ----------

