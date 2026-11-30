# Databricks notebook source
# MAGIC %run ../../../Includes/_serverless_common

# COMMAND ----------

DA.reset_lesson()
DA.init(datasets=["ecommerce"])

# COMMAND ----------

DA.paths.events_json = f"{DA.paths.datasets}/ecommerce/raw/events-500k-json"

# Create a user-specific copy of the users-csv (in the lesson's working Volume)
DA.paths.users_csv = f"{DA.paths.working_dir}/users-csv"
dbutils.fs.cp(f"{DA.paths.datasets}/ecommerce/raw/users-500k-csv", DA.paths.users_csv, True)

# COMMAND ----------

DA.conclude_setup()                      # Conclude setup by advertising environmental changes
