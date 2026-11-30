# Databricks notebook source
# MAGIC %run ../../../Includes/_serverless_common

# COMMAND ----------

DA.reset_lesson()
DA.init(datasets=["ecommerce"])

# Create a user-specific copy of the products-csv (in the lesson's working Volume)
DA.paths.products_csv = f"{DA.paths.working_dir}/products-csv"
dbutils.fs.cp(f"{DA.paths.datasets}/ecommerce/raw/products-csv", DA.paths.products_csv, True)

DA.conclude_setup()                      # Conclude setup by advertising environmental changes
