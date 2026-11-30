# Databricks notebook source
# MAGIC %run ./Classroom-Setup-05.2-Common

# COMMAND ----------

DA.init(datasets=["healthcare"])

DA.paths.stream_path = f"{DA.paths.working_dir}/stream"

DA.conclude_setup()
