# Databricks notebook source
# MAGIC %md-sandbox
# MAGIC
# MAGIC <div style="text-align: center; line-height: 0; padding-top: 9px;">
# MAGIC   <img src="https://databricks.com/wp-content/uploads/2018/03/db-academy-rgb-1200px.png" alt="Databricks Learning" style="width: 600px">
# MAGIC </div>

# COMMAND ----------

# MAGIC %md
# MAGIC ## Managing Data Access for Analytics
# MAGIC This module is part of the Data Engineer Learning Path by Databricks Academy.
# MAGIC
# MAGIC > **Serverless version:** this module runs on serverless compute in Databricks Free Edition, a single-user, Unity Catalog-only workspace. Per-user catalogs are replaced by schemas in the `workspace` catalog, and everything that needs a second user, an *analysts* group, account or workspace administration is shown as commented-out examples or as reference material.
# MAGIC
# MAGIC #### Lessons
# MAGIC Slides: Introduction to Unity Catalog<br>
# MAGIC DE 6.1 - [Create and Govern Data with UC]($./DE 6.1 - Create and Govern Data with UC)<br>
# MAGIC DE 6.2 - [Create and Share Tables in Unity Catalog]($./DE 6.2 - Create and Share Tables in Unity Catalog)<br>
# MAGIC DE 6.3 - [Create Views and Limit Table Access]($./DE 6.3 - Create Views and Limit Table Access)<br>
# MAGIC
# MAGIC
# MAGIC #### Administration with Unity Catalog - OPTIONAL
# MAGIC DE 6.99 - OPTIONAL Administration<br>
# MAGIC DE 6.99.2 - [Create compute resources for Unity Catalog access]($./DE 6.99 - OPTIONAL Administration/DE 6.99.2 - Create compute resources for Unity Catalog access) (reference only)<br>
# MAGIC DE 6.99.3 - [Upgrade a Table to Unity Catalog]($./DE 6.99 - OPTIONAL Administration/DE 6.99.3 - OPTIONAL Upgrade a Table to Unity Catalog)<br>
# MAGIC
# MAGIC
# MAGIC #### Prerequisites
# MAGIC * Beginning-level knowledge of the Databricks Lakehouse platform (high-level knowledge the structure and benefits of the Lakehouse platform)
# MAGIC * Beginning-level knowledge of SQL (ability to understand and construct basic queries)
# MAGIC
# MAGIC
# MAGIC #### Technical Considerations
# MAGIC This module runs on serverless compute with Unity Catalog, for example in [Databricks Free Edition](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations). Free Edition has a single user and no account console, so the original exercises that require administration access (creating catalogs, groups, compute resources, or a second user to test grants) cannot be performed there. Those steps are kept as commented-out examples with an explanation. In a workspace where you have the required administration access, you can uncomment and run them.

# COMMAND ----------

# MAGIC %md-sandbox
# MAGIC &copy; 2023 Databricks, Inc. All rights reserved.<br/>
# MAGIC Apache, Apache Spark, Spark and the Spark logo are trademarks of the <a href="https://www.apache.org/">Apache Software Foundation</a>.<br/>
# MAGIC <br/>
# MAGIC <a href="https://databricks.com/privacy-policy">Privacy Policy</a> | <a href="https://databricks.com/terms-of-use">Terms of Use</a> | <a href="https://help.databricks.com/">Support</a>
