# Databricks notebook source
# MAGIC %run ./Classroom-Setup-05.1-Common

# COMMAND ----------

# This notebook is the `Reset` task of the job. It must not drop the lesson schema: once the pipeline of the lesson
# exists, the schema contains tables that are owned by the pipeline. It only makes sure that the schema and the
# working Volume exist and removes the files landed by earlier runs.
DA.init(datasets=["retail-org", "retail-pipeline"])

DA.dlt_data_factory = DataFactory()

try:
    dbutils.fs.rm(DA.paths.stream_source, True)
except Exception:
    pass  # nothing to remove
print(f"Reset complete: {DA.paths.stream_source} is empty.")

DA.conclude_setup()
