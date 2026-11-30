# Databricks notebook source
# MAGIC %run ../../../Includes/_serverless_common

# COMMAND ----------

DA.reset_lesson()
DA.init(datasets=["ecommerce"])

# COMMAND ----------

# Create a user-specific copy of the sales-csv in the lesson Volume: /Volumes/workspace/dea_course/working/sales-csv
# (the original lesson also built a SQLite database for the JDBC demo; JDBC to a local file is not possible on serverless)
DA.paths.sales_csv = f"{DA.paths.working_dir}/sales-csv"
dbutils.fs.cp(f"{DA.paths.datasets}/ecommerce/raw/sales-csv", DA.paths.sales_csv, True)

# COMMAND ----------

DA.conclude_setup()
