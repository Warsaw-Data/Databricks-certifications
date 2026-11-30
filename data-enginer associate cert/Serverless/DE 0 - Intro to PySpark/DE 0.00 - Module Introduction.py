# Databricks notebook source
# MAGIC %md-sandbox
# MAGIC
# MAGIC <div style="text-align: center; line-height: 0; padding-top: 9px;">
# MAGIC   <img src="https://databricks.com/wp-content/uploads/2018/03/db-academy-rgb-1200px.png" alt="Databricks Learning" style="width: 600px">
# MAGIC </div>

# COMMAND ----------

# MAGIC %md
# MAGIC ## Introduction to PySpark Programming
# MAGIC
# MAGIC This module is part of the Data Engineer Learning Path by Databricks Academy.
# MAGIC
# MAGIC #### DataFrames
# MAGIC | Type | Lesson |
# MAGIC | --- | --- |
# MAGIC | Demo | [DE 0.01 - Spark SQL]($./DE 0.01 - Spark SQL) |
# MAGIC | Lab | [DE 0.02L - Spark SQL Lab]($./DE 0.02L - Spark SQL Lab) |
# MAGIC | Demo | [DE 0.03 - DataFrame & Column]($./DE 0.03 - DataFrame & Column) |
# MAGIC | Lab | [DE 0.04L - Purchase Revenues Lab]($./DE 0.04L - Purchase Revenues Lab) |
# MAGIC | Demo | [DE 0.05 - Aggregation]($./DE 0.05 - Aggregation) |
# MAGIC | Lab | [DE 0.06L - Revenue by Traffic Lab]($./DE 0.06L - Revenue by Traffic Lab) |
# MAGIC
# MAGIC #### Functions
# MAGIC | Type | Lesson |
# MAGIC | --- | --- |
# MAGIC | Demo | [DE 0.07 - Reader & Writer]($./DE 0.07 - Reader & Writer) |
# MAGIC | Lab | [DE 0.08L - Ingesting Data Lab]($./DE 0.08L - Ingesting Data Lab) |
# MAGIC | Demo | [DE 0.09 - Datetimes]($./DE 0.09 - Datetimes) |
# MAGIC | Demo | [DE 0.10 - Complex Types]($./DE 0.10 - Complex Types) |
# MAGIC | Demo | [DE 0.11 - Additional Functions]($./DE 0.11 - Additional Functions) |
# MAGIC | Lab | [DE 0.12L - Abandoned Carts Lab]($./DE 0.12L - Abandoned Carts Lab) |
# MAGIC
# MAGIC #### Query Execution
# MAGIC | Type | Lesson |
# MAGIC | --- | --- |
# MAGIC | Demo | [DE 0.13 - Query Optimization]($./DE 0.13 - Query Optimization) |

# COMMAND ----------

# MAGIC %md
# MAGIC > **Serverless version:** this module runs on serverless compute (Databricks Free Edition). The BedBricks datasets are **synthetic**: they are generated into the Unity Catalog Volume `/Volumes/workspace/dea_datasets/course`, and the lesson tables (`events`, `sales`, `users`, `products`) are created in the schema `workspace.dea_course`. Row counts and values therefore differ from the original Academy data (for example, the `events` table has 16,906 rows, `sales` 766, `users` 3,000 and `products` 12), and the **CHECK YOUR WORK** cells use the values of the synthetic data. Lessons that relied on features that are not available on serverless (Scala cells, the Spark UI, JDBC to an external database) were adapted; see the notes at the top of each lesson.

# COMMAND ----------

# MAGIC %md-sandbox
# MAGIC &copy; 2023 Databricks, Inc. All rights reserved.<br/>
# MAGIC Apache, Apache Spark, Spark and the Spark logo are trademarks of the <a href="https://www.apache.org/">Apache Software Foundation</a>.<br/>
# MAGIC <br/>
# MAGIC <a href="https://databricks.com/privacy-policy">Privacy Policy</a> | <a href="https://databricks.com/terms-of-use">Terms of Use</a> | <a href="https://help.databricks.com/">Support</a>