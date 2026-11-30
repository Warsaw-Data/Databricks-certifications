# Databricks notebook source
# MAGIC %run ./Classroom-Setup-05.1-Common

# COMMAND ----------

reset_lesson_safely()
DA.init(datasets=["retail-org", "retail-pipeline"])

DA.dlt_data_factory = DataFactory()

DA.conclude_setup()
