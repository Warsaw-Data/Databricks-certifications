# Databricks notebook source
# MAGIC %run ../../../Includes/_serverless_common

# COMMAND ----------

# MAGIC %run ./Classroom-Setup-00-common

# COMMAND ----------

DA.reset_lesson()
DA.init(datasets=["ecommerce"])

_setup_tables(create_raw=True)

DA.conclude_setup()
