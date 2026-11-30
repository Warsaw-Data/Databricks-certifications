# Databricks notebook source
# MAGIC %md-sandbox
# MAGIC
# MAGIC <div style="text-align: center; line-height: 0; padding-top: 9px;">
# MAGIC   <img src="https://databricks.com/wp-content/uploads/2018/03/db-academy-rgb-1200px.png" alt="Databricks Learning" style="width: 600px">
# MAGIC </div>

# COMMAND ----------

# MAGIC %md
# MAGIC # Exploring the Pipeline Events Logs
# MAGIC
# MAGIC Lakeflow Spark Declarative Pipelines (formerly Delta Live Tables, DLT) use the event logs to store much of the important information used to manage, report, and understand what's happening during pipeline execution.
# MAGIC
# MAGIC Below, we provide a number of useful queries to explore the event log and gain greater insight into your pipelines.

# COMMAND ----------

# MAGIC %md
# MAGIC > **⚠️ This section may be outdated.** The event log is no longer read from the `system/events` directory of a storage location: it is a hidden table in the pipeline's default catalog and schema that you query with the `event_log` function (or that you can publish under a name of your choice in the pipeline settings). Dataset names in the events are now fully qualified (`catalog.schema.table`). See the current documentation: [Pipeline event log](https://docs.databricks.com/aws/en/ldp/monitor-event-logs).
# MAGIC
# MAGIC > **Serverless version:** the event log is read with `event_log(TABLE(workspace.dea_course.orders_bronze))`, where `orders_bronze` is any table of your pipeline, and the latest update ID is kept in a temporary view instead of a Spark configuration value. Only the owner of the pipeline (you) can query its event log.

# COMMAND ----------

# MAGIC %run ./Includes/Classroom-Setup-04.4

# COMMAND ----------

# MAGIC %md
# MAGIC ## Query Event Log
# MAGIC The event log is managed as a Delta Lake table with some of the more important fields stored as nested JSON data.
# MAGIC
# MAGIC The query below shows how simple it is to read this table and created a DataFrame and temporary view for interactive querying.

# COMMAND ----------

event_log = spark.sql("SELECT * FROM event_log(TABLE(workspace.dea_course.orders_bronze))")
event_log.createOrReplaceTempView("event_log_raw")

display(event_log)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Set Latest Update ID
# MAGIC
# MAGIC In many cases, you may wish to gain updates about the latest update (or the last N updates) to your pipeline.
# MAGIC
# MAGIC We can easily capture the most recent update ID with a SQL query.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TEMP VIEW latest_update AS
# MAGIC SELECT origin.update_id AS id
# MAGIC FROM event_log_raw
# MAGIC WHERE event_type = 'create_update'
# MAGIC ORDER BY timestamp DESC LIMIT 1;
# MAGIC
# MAGIC SELECT id AS latest_update_id FROM latest_update;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Perform Audit Logging
# MAGIC
# MAGIC Events related to running pipelines and editing configurations are captured as **`user_action`**.
# MAGIC
# MAGIC Yours should be the only **`user_name`** for the pipeline you configured during this lesson.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT timestamp, details:user_action:action, details:user_action:user_name
# MAGIC FROM event_log_raw 
# MAGIC WHERE event_type = 'user_action'

# COMMAND ----------

# MAGIC %md
# MAGIC ## Examine Lineage
# MAGIC
# MAGIC Pipelines provide built-in lineage information for how data flows through your table.
# MAGIC
# MAGIC While the query below only indicates the direct predecessors for each table, this information can easily be combined to trace data in any table back to the point it entered the lakehouse.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT details:flow_definition.output_dataset, details:flow_definition.input_datasets 
# MAGIC FROM event_log_raw 
# MAGIC WHERE event_type = 'flow_definition' AND 
# MAGIC       origin.update_id = (SELECT id FROM latest_update)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Examine Data Quality Metrics
# MAGIC
# MAGIC Finally, data quality metrics can be extremely useful for both long term and short term insights into your data.
# MAGIC
# MAGIC Below, we capture the metrics for each constraint for the latest update of the pipeline.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT row_expectations.dataset as dataset,
# MAGIC        row_expectations.name as expectation,
# MAGIC        SUM(row_expectations.passed_records) as passing_records,
# MAGIC        SUM(row_expectations.failed_records) as failing_records
# MAGIC FROM
# MAGIC   (SELECT explode(
# MAGIC             from_json(details :flow_progress :data_quality :expectations,
# MAGIC                       "array<struct<name: string, dataset: string, passed_records: int, failed_records: int>>")
# MAGIC           ) row_expectations
# MAGIC    FROM event_log_raw
# MAGIC    WHERE event_type = 'flow_progress' AND 
# MAGIC          origin.update_id = (SELECT id FROM latest_update)
# MAGIC   )
# MAGIC GROUP BY row_expectations.dataset, row_expectations.name

# COMMAND ----------

# MAGIC %md-sandbox
# MAGIC &copy; 2023 Databricks, Inc. All rights reserved.<br/>
# MAGIC Apache, Apache Spark, Spark and the Spark logo are trademarks of the <a href="https://www.apache.org/">Apache Software Foundation</a>.<br/>
# MAGIC <br/>
# MAGIC <a href="https://databricks.com/privacy-policy">Privacy Policy</a> | <a href="https://databricks.com/terms-of-use">Terms of Use</a> | <a href="https://help.databricks.com/">Support</a>
