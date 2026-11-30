# Databricks notebook source
# MAGIC %md-sandbox
# MAGIC
# MAGIC <div style="text-align: center; line-height: 0; padding-top: 9px;">
# MAGIC   <img src="https://databricks.com/wp-content/uploads/2018/03/db-academy-rgb-1200px.png" alt="Databricks Learning" style="width: 600px">
# MAGIC </div>

# COMMAND ----------

# MAGIC %md
# MAGIC ## Manage Data with Delta Lake
# MAGIC This module is part of the Data Engineer Learning Path by Databricks Academy.
# MAGIC
# MAGIC > **Serverless version:** this copy of the module is adapted to Databricks Free Edition, which provides **serverless compute only** and Unity Catalog. All tables are **managed** tables, and the data used in the lessons is synthetic, so counts differ from the original course.
# MAGIC
# MAGIC #### Lessons
# MAGIC Slides: What is Delta Lake <br>
# MAGIC [DE 3.1 - Schemas and Tables]($./DE 3.1 - Schemas and Tables) <br>
# MAGIC [DE 3.2 - Version and Optimize Delta Tables]($./DE 3.2 - Version and Optimize Delta Tables) <br>
# MAGIC [DE 3.3 - Manipulate Delta Tables Lab]($./DE 3.3L - Manipulate Delta Tables Lab) <br>
# MAGIC [DE 3.4 - Set Up Delta Tables]($./DE 3.4 - Set Up Delta Tables) <br>
# MAGIC [DE 3.5 - Load Data into Delta Lake]($./DE 3.5 - Load Data into Delta Lake) <br>
# MAGIC [DE 3.6 - Load Data Lab]($./DE 3.6L - Load Data Lab) <br>
# MAGIC
# MAGIC #### Prerequisites
# MAGIC * Beginner familiarity with cloud computing concepts (virtual machines, object storage, etc.)
# MAGIC * Ability to perform basic code development tasks using the Databricks workspace (run code in notebooks, use basic notebook operations, import Git folders, etc)
# MAGIC * Beginning programming experience with Spark SQL
# MAGIC   * Extract data from a variety of file formats and data sources
# MAGIC   * Apply a number of common transformations to clean data
# MAGIC   * Reshape and manipulate complex data using advanced built-in functions
# MAGIC
# MAGIC
# MAGIC #### Technical Considerations
# MAGIC * This copy targets **serverless compute** (Databricks Free Edition) and Unity Catalog, but has not been tested on a Databricks workspace.
# MAGIC * Notebooks use the `workspace` catalog and write only to the `workspace.dea_course` and `workspace.dea_datasets` schemas.
# MAGIC * Serverless compute does not allow setting most Spark configuration properties (for example the **`VACUUM`** retention check) and Unity Catalog does not expose the storage path of managed tables, so the lessons use **`DESCRIBE DETAIL`** and **`DESCRIBE HISTORY`** instead of listing table files. See [Serverless compute limitations](https://docs.databricks.com/aws/en/compute/serverless/limitations) and [Databricks Free Edition limitations](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations).
# MAGIC * The legacy Databricks Community Edition is not supported.

# COMMAND ----------

# MAGIC %md-sandbox
# MAGIC &copy; 2023 Databricks, Inc. All rights reserved.<br/>
# MAGIC Apache, Apache Spark, Spark and the Spark logo are trademarks of the <a href="https://www.apache.org/">Apache Software Foundation</a>.<br/>
# MAGIC <br/>
# MAGIC <a href="https://databricks.com/privacy-policy">Privacy Policy</a> | <a href="https://databricks.com/terms-of-use">Terms of Use</a> | <a href="https://help.databricks.com/">Support</a>
