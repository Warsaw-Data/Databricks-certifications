# Databricks notebook source
# MAGIC %run ./Classroom-Setup-04-Common

# COMMAND ----------

DA.reset_lesson()
DA.init(datasets=["retail-pipeline"])

DA.dlt_data_factory = DataFactory()

DA.dlt_data_factory.load()

DA.conclude_setup()
