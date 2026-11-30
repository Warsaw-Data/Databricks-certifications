# Databricks notebook source
# MAGIC %md-sandbox
# MAGIC
# MAGIC <div style="text-align: center; line-height: 0; padding-top: 9px;">
# MAGIC   <img src="https://databricks.com/wp-content/uploads/2018/03/db-academy-rgb-1200px.png" alt="Databricks Learning" style="width: 600px">
# MAGIC </div>

# COMMAND ----------

# MAGIC %md
# MAGIC # Lakeflow Spark Declarative Pipelines (formerly Delta Live Tables, DLT): Python vs SQL
# MAGIC
# MAGIC In this lesson we will be reviewing key differences between the Python and SQL implementations of Lakeflow Spark Declarative Pipelines
# MAGIC
# MAGIC By the end of this lesson you will be able to: 
# MAGIC
# MAGIC * Identify key differences between the Python and SQL implementations of pipelines

# COMMAND ----------

# MAGIC %md
# MAGIC > **⚠️ This section may be outdated.** The Python module `dlt` was replaced by `from pyspark import pipelines as dp` (`@dp.table`, `@dp.materialized_view`, `@dp.expect`, ...; `import dlt` still works), and the SQL statements `CREATE ... LIVE TABLE` were replaced by `CREATE OR REFRESH STREAMING TABLE` and `CREATE OR REFRESH MATERIALIZED VIEW`. See the current documentation: [Lakeflow Spark Declarative Pipelines](https://docs.databricks.com/aws/en/ldp/).

# COMMAND ----------

# MAGIC %md # Python vs SQL
# MAGIC | Python | SQL | Notes |
# MAGIC |--------|--------|--------|
# MAGIC | Python API | Proprietary SQL API |  |
# MAGIC | No syntax check | Has syntax checks| In Python, if you run a pipeline notebook cell on its own it will show in error, whereas in SQL it will check if the command is syntactically valid and tell you. In both cases, individual notebook cells are not supposed to be run for pipelines. |
# MAGIC | A note on imports | None | The dlt module (or `pyspark.pipelines`, imported as `dp`) should be explicitly imported into your Python notebook libraries. In SQL, this is not the case. |
# MAGIC | Tables as DataFrames | Tables as query results | The Python DataFrame API allows for multiple transformations of a dataset by stringing multiple API calls together. Compared to SQL, those same transformations must be saved in temporary tables as they are transformed. |
# MAGIC |@dlt.table()  | SELECT statement | In SQL, the core logic of your query, containing transformations you make to your data, is contained in the SELECT statement. In Python, data transformations are specified when you configure options for @dlt.table().  |
# MAGIC | @dlt.table(comment = "Python comment",table_properties = {"quality": "silver"}) | COMMENT "SQL comment"       TBLPROPERTIES ("quality" = "silver") | This is how you add comments and table properties in Python vs. SQL |

# COMMAND ----------

# MAGIC %md-sandbox
# MAGIC &copy; 2023 Databricks, Inc. All rights reserved.<br/>
# MAGIC Apache, Apache Spark, Spark and the Spark logo are trademarks of the <a href="https://www.apache.org/">Apache Software Foundation</a>.<br/>
# MAGIC <br/>
# MAGIC <a href="https://databricks.com/privacy-policy">Privacy Policy</a> | <a href="https://databricks.com/terms-of-use">Terms of Use</a> | <a href="https://help.databricks.com/">Support</a>
