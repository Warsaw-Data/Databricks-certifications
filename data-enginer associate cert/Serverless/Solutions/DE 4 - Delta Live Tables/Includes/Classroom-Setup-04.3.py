# Databricks notebook source
# MAGIC %run ./Classroom-Setup-04-Common

# COMMAND ----------

# Continues where the previous lessons left off, don't remove assets
# DA.reset_lesson()
DA.init(datasets=["retail-pipeline"])

DA.dlt_data_factory = DataFactory()

# Land the first batch only if nothing was landed yet; otherwise keep the batches that are already in the stream source
if DA.dlt_data_factory.current_batch == 0:
    DA.dlt_data_factory.load()

DA.conclude_setup()
