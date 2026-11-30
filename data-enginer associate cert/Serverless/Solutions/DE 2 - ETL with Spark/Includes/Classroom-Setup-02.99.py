# Databricks notebook source
# MAGIC %run ../../../Includes/_serverless_common

# COMMAND ----------

DA.reset_lesson()
DA.init(datasets=["ecommerce"])

print()
DA.clone_source_table("sales", f"{DA.paths.datasets}/ecommerce/delta", "sales_hist")
DA.clone_source_table("events", f"{DA.paths.datasets}/ecommerce/delta", "events_hist")
DA.clone_source_table("events_raw", f"{DA.paths.datasets}/ecommerce/delta")
DA.clone_source_table("item_lookup", f"{DA.paths.datasets}/ecommerce/delta")
    
DA.conclude_setup()
