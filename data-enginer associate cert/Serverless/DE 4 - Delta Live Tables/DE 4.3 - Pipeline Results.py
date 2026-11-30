# Databricks notebook source
# MAGIC %md-sandbox
# MAGIC
# MAGIC <div style="text-align: center; line-height: 0; padding-top: 9px;">
# MAGIC   <img src="https://databricks.com/wp-content/uploads/2018/03/db-academy-rgb-1200px.png" alt="Databricks Learning" style="width: 600px">
# MAGIC </div>

# COMMAND ----------

# MAGIC %md
# MAGIC # Exploring the Results of a Lakeflow Spark Declarative Pipeline (formerly Delta Live Tables, DLT)
# MAGIC
# MAGIC
# MAGIC
# MAGIC While pipelines abstract away many of the complexities associated with running production ETL on Databricks, many folks may wonder what's actually happening under the hood.
# MAGIC
# MAGIC In this notebook, we'll avoid getting too far into the weeds, but will explore how data and metadata are persisted by pipelines.

# COMMAND ----------

# MAGIC %md
# MAGIC > **⚠️ This section may be outdated.** Pipelines no longer have a configurable storage location with `system`, `tables`, and `checkpoints` directories: serverless pipelines publish their tables to a Unity Catalog schema, and the event log is a hidden table that you read with the `event_log` function. See the current documentation: [Pipeline event log](https://docs.databricks.com/aws/en/ldp/monitor-event-logs).
# MAGIC
# MAGIC > **Serverless version:** the tables are queried in the schema `workspace.dea_course`, and the *Examining Data Files* section of the original lesson (listing the storage location) is replaced by a look at the table metadata and at the event log.

# COMMAND ----------

# MAGIC %run ./Includes/Classroom-Setup-04.3

# COMMAND ----------

# MAGIC %md
# MAGIC This lesson continues with the pipeline that you configured with Notebook #1 and Notebook #2 in the previous lessons. Make sure its latest update has finished, then run the cell below to check that its tables exist.

# COMMAND ----------

DA.validate_pipeline_output("orders", "customers")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Querying Tables in the Target Schema
# MAGIC
# MAGIC As long as a default (target) catalog and schema are specified during pipeline configuration, tables should be available to users throughout your Databricks environment.
# MAGIC
# MAGIC Run the cell below to see the tables registered to the schema used in this demo.

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW TABLES IN workspace.dea_course;

# COMMAND ----------

# MAGIC %md
# MAGIC Note that the view we defined in our pipeline is absent from our tables list.
# MAGIC
# MAGIC Query results from the **`orders_bronze`** table.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM workspace.dea_course.orders_bronze

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC Recall that **`orders_bronze`** was defined as a streaming table in the pipeline, but our results here are static.
# MAGIC
# MAGIC Because pipelines use Delta Lake to store all tables, each time a query is executed, we will always return the most recent version of the table. But queries outside of the pipeline will return snapshot results from pipeline tables, regardless of how they were defined.
# MAGIC
# MAGIC The source data consists of 189 orders in total (spread over 10 batches). After you landed every batch and the pipeline processed them, **`orders_bronze`** contains 189 rows; until then it only contains the orders of the batches processed so far.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Examine Results of `APPLY CHANGES INTO`
# MAGIC
# MAGIC Recall that the **customers_silver** table was implemented with changes from a CDC feed applied as Type 1 SCD.
# MAGIC
# MAGIC Let's query this table below.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM workspace.dea_course.customers_silver

# COMMAND ----------

# MAGIC %md
# MAGIC Note the **`customers_silver`** table correctly represents the current active state of our Type 1 table with changes applied (one row per **`customer_id`**, without the deleted customers), and does not include the **`operation`** field or any bookkeeping fields used to apply the changes.
# MAGIC
# MAGIC This is because **`customers_silver`** is a streaming table that the pipeline keeps up to date; the pipeline uses internal metadata to ensure that updates are applied in the correct order to materialize results correctly. (In the original, Hive metastore based version of this lesson, this table was a view against a hidden table named **__apply_changes_storage_customers_silver** with the extra fields **__Timestamp**, **__DeleteVersion**, and **__UpsertVersion**. Unity Catalog pipelines keep that internal table out of the published schema, so it is not listed or meant to be queried.)
# MAGIC
# MAGIC We can inspect the table if we run **`DESCRIBE EXTENDED`**.

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE EXTENDED workspace.dea_course.customers_silver

# COMMAND ----------

# MAGIC %md
# MAGIC ## Examining Table Metadata
# MAGIC
# MAGIC The data files of the tables are managed by Unity Catalog, so there is no storage location to browse. Run the following cell to look at the metadata of one of the pipeline tables.
# MAGIC
# MAGIC You can also open the table in **Catalog Explorer** and review its **Details** tab.

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE EXTENDED workspace.dea_course.orders_bronze

# COMMAND ----------

# MAGIC %md
# MAGIC ## Examining the Event Log
# MAGIC
# MAGIC The pipeline also captures events associated with its execution in an event log. The event log is stored as a hidden Delta table in the default catalog and schema of the pipeline; you read it with the **`event_log`** table-valued function, passing the name of any table that is produced by the pipeline (or the pipeline ID). Only the owner of the pipeline can query the event log.

# COMMAND ----------

display(spark.sql("SELECT * FROM event_log(TABLE(workspace.dea_course.orders_bronze))"))

# COMMAND ----------

# MAGIC %md
# MAGIC We'll dive deeper into the metrics in the notebook that follows.

# COMMAND ----------

# MAGIC %md-sandbox
# MAGIC &copy; 2023 Databricks, Inc. All rights reserved.<br/>
# MAGIC Apache, Apache Spark, Spark and the Spark logo are trademarks of the <a href="https://www.apache.org/">Apache Software Foundation</a>.<br/>
# MAGIC <br/>
# MAGIC <a href="https://databricks.com/privacy-policy">Privacy Policy</a> | <a href="https://databricks.com/terms-of-use">Terms of Use</a> | <a href="https://help.databricks.com/">Support</a>
