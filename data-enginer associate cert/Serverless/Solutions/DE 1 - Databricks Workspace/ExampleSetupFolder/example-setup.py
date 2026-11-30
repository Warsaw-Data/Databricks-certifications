# Databricks notebook source
# MAGIC %run ../../../Includes/_serverless_common

# COMMAND ----------

DA.reset_lesson()
DA.init(datasets=["nyctaxi-with-zipcodes"])
DA.conclude_setup()

# COMMAND ----------

# ANSWER
my_name = "Donald Duck"

# COMMAND ----------

example_df = spark.range(16)
