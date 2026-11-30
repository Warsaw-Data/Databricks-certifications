# Databricks notebook source
# MAGIC %run ../Includes/Classroom-Setup-05.2.4L

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC
# MAGIC # Exploring the Results of a Pipeline
# MAGIC
# MAGIC > **Serverless version:** pipelines on serverless compute publish their tables to Unity Catalog and manage their own storage, so there is no storage location to browse (the `system` and `tables` directories of the original lesson). The files that the pipeline reads are in the landing directory in a Volume, and the pipeline event log is queried with the `event_log` function.
# MAGIC
# MAGIC > **⚠️ This section may be outdated.** Pipelines (formerly Delta Live Tables) no longer expose a `system/events` storage directory; the event log is a hidden table in Unity Catalog that is queried with the `event_log` function or can be published to a table. See the current documentation: [Pipeline event log](https://docs.databricks.com/aws/en/ldp/monitor-event-logs).
# MAGIC
# MAGIC Run the following cell to enumerate the files landed in the Volume that the pipeline reads (the `source` setting of the pipeline):

# COMMAND ----------

files = dbutils.fs.ls(DA.paths.stream_path)
display(files)

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC
# MAGIC The event log of a pipeline captures the events associated with the pipeline (updates, flows, data quality, ...).
# MAGIC
# MAGIC The event log is stored as a Delta table. 
# MAGIC
# MAGIC Let's query the event log of the pipeline that published the gold table.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM event_log(TABLE(workspace.dea_course.daily_patient_avg)) ORDER BY timestamp DESC

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC
# MAGIC The data quality metrics of the expectations (such as `positive_heartrate`) are part of the `flow_progress` events:

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   row_expectations.dataset AS dataset,
# MAGIC   row_expectations.name AS expectation,
# MAGIC   SUM(row_expectations.passed_records) AS passing_records,
# MAGIC   SUM(row_expectations.failed_records) AS failing_records
# MAGIC FROM (
# MAGIC   SELECT explode(
# MAGIC     from_json(
# MAGIC       details:flow_progress:data_quality:expectations,
# MAGIC       "array<struct<name: string, dataset: string, passed_records: int, failed_records: int>>"
# MAGIC     )
# MAGIC   ) AS row_expectations
# MAGIC   FROM event_log(TABLE(workspace.dea_course.daily_patient_avg))
# MAGIC   WHERE event_type = 'flow_progress'
# MAGIC )
# MAGIC GROUP BY row_expectations.dataset, row_expectations.name

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC
# MAGIC Let's query the gold table.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM workspace.dea_course.daily_patient_avg

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC
# MAGIC The original lesson ended with `DA.cleanup()`. Do not drop the lesson schema in this task: it still contains the tables owned by the pipeline. Follow the clean-up steps of the lab instructions instead (delete the job and the pipeline first).
