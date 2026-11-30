# Databricks notebook source
# MAGIC %run ../../../Includes/_serverless_common

# COMMAND ----------

DA.reset_lesson()
DA.init(datasets=["flights"])

# the lesson creates this schema; drop leftovers of an interrupted run
spark.sql(f"DROP SCHEMA IF EXISTS {DA.catalog_name}.{DA.schema_name}_default_location CASCADE")

DA.conclude_setup()
