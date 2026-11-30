# Databricks notebook source
# MAGIC %md-sandbox
# MAGIC
# MAGIC <div style="text-align: center; line-height: 0; padding-top: 9px;">
# MAGIC   <img src="https://databricks.com/wp-content/uploads/2018/03/db-academy-rgb-1200px.png" alt="Databricks Learning" style="width: 600px">
# MAGIC </div>

# COMMAND ----------

# MAGIC %md
# MAGIC ## Building Data Pipelines with Lakeflow Spark Declarative Pipelines (formerly Delta Live Tables)
# MAGIC This module is part of the Data Engineer Learning Path by Databricks Academy.
# MAGIC
# MAGIC > **⚠️ This module may be outdated.** Delta Live Tables (DLT) is now called Lakeflow Spark Declarative Pipelines: pipelines are managed under **Jobs & Pipelines**, edited in the Lakeflow Pipelines Editor, and their tables are called streaming tables and materialized views. The lessons keep the original DLT names and syntax, which still work. See the current documentation: [Lakeflow Spark Declarative Pipelines](https://docs.databricks.com/aws/en/ldp/).
# MAGIC
# MAGIC > **Serverless version:** this module runs in Databricks Free Edition. Pipelines run on serverless compute (no cluster policy, no `spark.master` setting, no storage location), publish their tables to the schema `workspace.dea_course`, and you create them manually in the UI (Free Edition allows one active pipeline per pipeline type). The source data is synthetic: 10 batches (`00.json` to `09.json`) with 189 orders, 173 customer change records, and 359 order status records in total.
# MAGIC
# MAGIC #### Pipelines UI
# MAGIC
# MAGIC Slides: Introduction to Lakeflow Spark Declarative Pipelines (formerly Delta Live Tables) <br>
# MAGIC [DE 4.1 - Using the Pipelines UI]($./DE 4.1 - DLT UI Walkthrough) <br>
# MAGIC
# MAGIC #### Pipelines Syntax
# MAGIC DE 4.1.1 - Orders Pipeline: [SQL]($./DE 4.1A - SQL Pipelines/DE 4.1.1 - Orders Pipeline) or [Python]($./DE 4.1B - Python Pipelines/DE 4.1.1 - Orders Pipeline)<br>
# MAGIC DE 4.1.2 - Customers Pipeline: [SQL]($./DE 4.1A - SQL Pipelines/DE 4.1.2 - Customers Pipeline) or [Python]($./DE 4.1B - Python Pipelines/DE 4.1.2 - Customers Pipeline) <br>
# MAGIC [DE 4.2 - Python vs SQL]($./DE 4.2 - Python vs SQL) <br>
# MAGIC
# MAGIC #### Pipeline Results, Monitoring, and Troubleshooting
# MAGIC [DE 4.3 - Pipeline Results]($./DE 4.3 - Pipeline Results) <br>
# MAGIC [DE 4.4 - Pipeline Event Logs]($./DE 4.4 - Pipeline Event Logs) <br>
# MAGIC DE 4.1.3 - Status Pipeline: [SQL]($./DE 4.1A - SQL Pipelines/DE 4.1.3 - Status Pipeline) or [Python]($./DE 4.1B - Python Pipelines/DE 4.1.3 - Status Pipeline) <br>
# MAGIC [DE 4.99 - Land New Data]($./DE 4.99 - Land New Data) <br>
# MAGIC
# MAGIC #### Prerequisites
# MAGIC
# MAGIC * Beginner familiarity with cloud computing concepts (virtual machines, object storage, etc.)
# MAGIC * Ability to perform basic code development tasks using the Databricks Data Engineering & Data Science workspace (run code in notebooks, use basic notebook operations, import Git folders, etc)
# MAGIC * Beginning programming experience with Delta Lake
# MAGIC * Use Delta Lake DDL to create tables, compact files, restore previous table versions, and perform garbage collection of tables in the Lakehouse
# MAGIC   * Use CTAS to store data derived from a query in a Delta Lake table
# MAGIC   * Use SQL to perform complete and incremental updates to existing tables
# MAGIC * Beginning programming experience with Spark SQL or PySpark
# MAGIC   * Extract data from a variety of file formats and data sources
# MAGIC   * Apply a number of common transformations to clean data
# MAGIC   * Reshape and manipulate complex data using advanced built-in functions
# MAGIC * Production experience working with data warehouses and data lakes
# MAGIC
# MAGIC #### Technical Considerations
# MAGIC
# MAGIC * This module runs on serverless compute with Unity Catalog, for example in [Databricks Free Edition](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations). It has not been tested on a Databricks workspace.
# MAGIC * The notebooks in this module run on serverless compute; the pipelines you create run on serverless pipeline compute.
# MAGIC * Pipelines are created manually in the **Jobs & Pipelines** UI; the setup notebooks print the values you need to enter.

# COMMAND ----------

# MAGIC %md-sandbox
# MAGIC &copy; 2023 Databricks, Inc. All rights reserved.<br/>
# MAGIC Apache, Apache Spark, Spark and the Spark logo are trademarks of the <a href="https://www.apache.org/">Apache Software Foundation</a>.<br/>
# MAGIC <br/>
# MAGIC <a href="https://databricks.com/privacy-policy">Privacy Policy</a> | <a href="https://databricks.com/terms-of-use">Terms of Use</a> | <a href="https://help.databricks.com/">Support</a>
