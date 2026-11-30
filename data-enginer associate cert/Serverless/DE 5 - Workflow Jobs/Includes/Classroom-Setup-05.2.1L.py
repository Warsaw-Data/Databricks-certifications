# Databricks notebook source
# MAGIC %run ./Classroom-Setup-05.2-Common

# COMMAND ----------

reset_lesson_safely()
DA.init(datasets=["healthcare"])

DA.paths.stream_path = f"{DA.paths.working_dir}/stream"

DA.data_factory = DataFactory(DA.paths.stream_path)

DA.conclude_setup()
