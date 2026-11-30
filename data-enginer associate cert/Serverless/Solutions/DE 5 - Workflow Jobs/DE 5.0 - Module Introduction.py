# Databricks notebook source
# MAGIC %md-sandbox
# MAGIC
# MAGIC <div style="text-align: center; line-height: 0; padding-top: 9px;">
# MAGIC   <img src="https://databricks.com/wp-content/uploads/2018/03/db-academy-rgb-1200px.png" alt="Databricks Learning" style="width: 600px">
# MAGIC </div>

# COMMAND ----------

# MAGIC %md
# MAGIC ## Orchestration with Lakeflow Jobs (formerly Databricks Workflow Jobs)
# MAGIC This module is part of the Data Engineer Learning Path by Databricks Academy.
# MAGIC
# MAGIC > **Serverless version:** this copy of the module is adapted to Databricks Free Edition, which provides **serverless compute only**. Jobs run on serverless compute (there are no job clusters, cluster policies or pools), and the jobs and pipelines of the lessons are **created by hand in the UI** (**Jobs & Pipelines** in the sidebar) instead of with a REST API helper. The notebooks print the values to enter. The data is synthetic.
# MAGIC
# MAGIC > **⚠️ This section may be outdated.** Databricks Workflows is now called Lakeflow Jobs, the sidebar entry **Workflows** is now **Jobs & Pipelines**, and Delta Live Tables is now Lakeflow Spark Declarative Pipelines. See the current documentation: [Lakeflow Jobs](https://docs.databricks.com/aws/en/jobs/).
# MAGIC
# MAGIC #### Lessons
# MAGIC Lecture: Introduction to Workflows <br>
# MAGIC Lecture: Building and Monitoring Workflow Jobs <br>
# MAGIC Demo: Building and Monitoring Workflow Jobs <br>
# MAGIC DE 5.1 - Scheduling Tasks with the Jobs UI <br>
# MAGIC &nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;[DE 5.1.1 - Task Orchestration]($./DE 5.1 - Scheduling Tasks with the Jobs UI/DE 5.1.1 - Task Orchestration) <br>
# MAGIC &nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;[DE 5.1.2 - Reset]($./DE 5.1 - Scheduling Tasks with the Jobs UI/DE 5.1.2 - Reset) <br>
# MAGIC &nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;[DE 5.1.3 - DLT Job]($./DE 5.1 - Scheduling Tasks with the Jobs UI/DE 5.1.3 - DLT Job) <br>
# MAGIC DE 5.2L - Jobs Lab <br>
# MAGIC &nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;[DE 5.2.1L - Lab Instructions]($./DE 5.2L - Jobs Lab/DE 5.2.1L - Lab Instructions) <br>
# MAGIC &nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;[DE 5.2.2L - Batch Job]($./DE 5.2L - Jobs Lab/DE 5.2.2L - Batch Job) <br>
# MAGIC &nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;[DE 5.2.3L - DLT Job]($./DE 5.2L - Jobs Lab/DE 5.2.3L - DLT Job) <br>
# MAGIC &nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;[DE 5.2.4L - Query Results Job]($./DE 5.2L - Jobs Lab/DE 5.2.4L - Query Results Job) <br>
# MAGIC
# MAGIC #### Prerequisites
# MAGIC * Ability to perform basic code development tasks using the Databricks Data Engineering & Data Science workspace (run code in notebooks, use basic notebook operations, import Git folders (formerly Repos), etc)
# MAGIC * Ability to configure and run data pipelines using the Lakeflow Spark Declarative Pipelines (formerly Delta Live Tables, DLT) UI
# MAGIC * Beginner experience defining pipelines (formerly DLT) using SQL or PySpark
# MAGIC   * Ingest and process data using Auto Loader and PySpark syntax
# MAGIC   * Process Change Data Capture feeds with APPLY CHANGES INTO syntax
# MAGIC * Review pipeline event logs and results to troubleshoot pipeline syntax
# MAGIC * Production experience working with data warehouses and data lakes
# MAGIC
# MAGIC
# MAGIC #### Technical Considerations
# MAGIC * This copy targets **serverless compute** (Databricks Free Edition) and Unity Catalog, but has not been tested on a Databricks workspace.
# MAGIC * Notebooks use the `workspace` catalog and write only to the `workspace.dea_course` and `workspace.dea_datasets` schemas.
# MAGIC * Free Edition limits that matter in this module: a maximum of **5 concurrent job tasks** and **one active pipeline per pipeline type**. See [Databricks Free Edition limitations](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations) and [Serverless compute limitations](https://docs.databricks.com/aws/en/compute/serverless/limitations).
# MAGIC * The legacy Databricks Community Edition is not supported.

# COMMAND ----------

# MAGIC %md-sandbox
# MAGIC &copy; 2023 Databricks, Inc. All rights reserved.<br/>
# MAGIC Apache, Apache Spark, Spark and the Spark logo are trademarks of the <a href="https://www.apache.org/">Apache Software Foundation</a>.<br/>
# MAGIC <br/>
# MAGIC <a href="https://databricks.com/privacy-policy">Privacy Policy</a> | <a href="https://databricks.com/terms-of-use">Terms of Use</a> | <a href="https://help.databricks.com/">Support</a>
