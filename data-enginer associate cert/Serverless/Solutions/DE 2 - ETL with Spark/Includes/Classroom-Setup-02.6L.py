# Databricks notebook source
# MAGIC %run ../../../Includes/_serverless_common

# COMMAND ----------

DA.reset_lesson()
DA.init(datasets=["ecommerce"])

print()
DA.clone_source_table("events", f"{DA.paths.datasets}/ecommerce/delta")
DA.clone_source_table("sales", f"{DA.paths.datasets}/ecommerce/delta")
DA.clone_source_table("users", f"{DA.paths.datasets}/ecommerce/delta")
DA.clone_source_table("transactions", f"{DA.paths.datasets}/ecommerce/delta")

DA.conclude_setup()
