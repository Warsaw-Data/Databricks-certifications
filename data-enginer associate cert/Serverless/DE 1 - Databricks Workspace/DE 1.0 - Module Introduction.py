# Databricks notebook source
# MAGIC %md-sandbox
# MAGIC
# MAGIC <div style="text-align: center; line-height: 0; padding-top: 9px;">
# MAGIC   <img src="https://databricks.com/wp-content/uploads/2018/03/db-academy-rgb-1200px.png" alt="Databricks Learning" style="width: 600px">
# MAGIC </div>

# COMMAND ----------

# MAGIC %md
# MAGIC ## Introduction to the Databricks Workspace for Data Engineers
# MAGIC This module is part of the Data Engineer Learning Path by Databricks Academy. <br>
# MAGIC
# MAGIC > **Serverless version:** this copy of the module is adapted to Databricks Free Edition, which provides **serverless compute only**. Lesson text that describes classic clusters or older UI screens is kept for reference and marked as possibly outdated.
# MAGIC
# MAGIC #### Lessons
# MAGIC | Type | Lesson |
# MAGIC | --- | --- |
# MAGIC | Lecture | Databricks Architecture and Services |
# MAGIC | Demo | Navigating the Data Science & Engineering Workspace |
# MAGIC | Demo | [DE 1.1 - Create and Manage Interactive Clusters]($./DE 1.1 - Create and Manage Interactive Clusters) |
# MAGIC | Demo | [DE 1.2 - Notebook Basics]($./DE 1.2 - Notebook Basics) |
# MAGIC | Lecture | Git Versioning with Databricks Git folders (formerly Repos) |
# MAGIC | Demo | Using Databricks Git folders (formerly Repos) |
# MAGIC | Lab | [DE 1.3L - Getting Started with the Databricks Platform Lab]($./DE 1.3L - Getting Started with the Databricks Platform Lab) |
# MAGIC
# MAGIC #### Prerequisites
# MAGIC * Beginner experience using SQL to query data from enterprise data stores
# MAGIC * Beginner familiarity with cloud computing concepts (virtual machines, object storage, etc.)
# MAGIC
# MAGIC #### Technical Considerations
# MAGIC * This copy targets **serverless compute** (Databricks Free Edition) and Unity Catalog, but has not been tested on a Databricks workspace.
# MAGIC * Notebooks use the `workspace` catalog and write only to the `workspace.dea_course` and `workspace.dea_datasets` schemas.
# MAGIC * Serverless notebooks support Python and SQL (Scala and R are not supported). See [Serverless compute limitations](https://docs.databricks.com/aws/en/compute/serverless/limitations) and [Databricks Free Edition limitations](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations).
# MAGIC * The legacy Databricks Community Edition is not supported.

# COMMAND ----------

# MAGIC %md-sandbox
# MAGIC &copy; 2023 Databricks, Inc. All rights reserved.<br/>
# MAGIC Apache, Apache Spark, Spark and the Spark logo are trademarks of the <a href="https://www.apache.org/">Apache Software Foundation</a>.<br/>
# MAGIC <br/>
# MAGIC <a href="https://databricks.com/privacy-policy">Privacy Policy</a> | <a href="https://databricks.com/terms-of-use">Terms of Use</a> | <a href="https://help.databricks.com/">Support</a>