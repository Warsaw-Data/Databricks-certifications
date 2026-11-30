# Databricks notebook source
# MAGIC %run ./Classroom-Setup-05.2-Common

# COMMAND ----------

DA.init()

DA.paths.stream_path = f"{DA.paths.working_dir}/stream"

DA.conclude_setup()
