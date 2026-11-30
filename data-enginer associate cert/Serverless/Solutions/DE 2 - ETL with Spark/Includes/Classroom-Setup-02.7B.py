# Databricks notebook source
# MAGIC %run ../../../Includes/_serverless_common

# COMMAND ----------

DA.reset_lesson()
DA.init(datasets=["ecommerce"])

print()
DA.clone_source_table("sales", f"{DA.paths.datasets}/ecommerce/delta", "sales_hist")

DA.conclude_setup()
