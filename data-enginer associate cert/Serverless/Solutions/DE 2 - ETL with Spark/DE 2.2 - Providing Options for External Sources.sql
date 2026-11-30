-- Databricks notebook source
-- MAGIC %md-sandbox
-- MAGIC
-- MAGIC <div style="text-align: center; line-height: 0; padding-top: 9px;">
-- MAGIC   <img src="https://databricks.com/wp-content/uploads/2018/03/db-academy-rgb-1200px.png" alt="Databricks Learning" style="width: 600px">
-- MAGIC </div>

-- COMMAND ----------

-- MAGIC %md
-- MAGIC
-- MAGIC
-- MAGIC # Providing Options for External Sources
-- MAGIC While directly querying files works well for self-describing formats, many data sources require additional configurations or schema declaration to properly ingest records.
-- MAGIC
-- MAGIC In this lesson, we will create tables using external data sources. While these tables will not yet be stored in the Delta Lake format (and therefore not be optimized for the Lakehouse), this technique helps to facilitate extracting data from diverse external systems.
-- MAGIC
-- MAGIC ## Learning Objectives
-- MAGIC By the end of this lesson, you should be able to:
-- MAGIC - Use Spark SQL to configure options for extracting data from external sources
-- MAGIC - Create tables against external data sources for various file formats
-- MAGIC - Describe default behavior when querying tables defined against external sources

-- COMMAND ----------

-- MAGIC %md
-- MAGIC > **Serverless version:** in Unity Catalog, a table created with a `LOCATION` must be an *external table* on an external location, and it cannot point to files in a managed Volume. To keep the lesson runnable in Databricks Free Edition, the CSV source is registered as a **temporary view backed by a data source** (`CREATE TEMPORARY VIEW ... USING CSV OPTIONS (...)`), which accepts the same schema and options. The CSV files are a copy stored in the lesson Volume `/Volumes/workspace/dea_course/working/sales-csv`. The `REFRESH TABLE` command is not supported on serverless compute, so the refresh step is done by re-creating the view. The JDBC / SQLite demo is shown as a non-executed example, because serverless compute cannot reach a database file on a local disk.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC
-- MAGIC
-- MAGIC ## Run Setup
-- MAGIC
-- MAGIC The setup script will create the data and declare necessary values for the rest of this notebook to execute.

-- COMMAND ----------

-- MAGIC %run ./Includes/Classroom-Setup-02.2

-- COMMAND ----------

-- MAGIC %md
-- MAGIC
-- MAGIC
-- MAGIC ## When Direct Queries Don't Work 
-- MAGIC
-- MAGIC
-- MAGIC CSV files are one of the most common file formats, but a direct query against these files rarely returns the desired results.

-- COMMAND ----------

SELECT * FROM csv.`/Volumes/workspace/dea_course/working/sales-csv`

-- COMMAND ----------

-- MAGIC %md
-- MAGIC
-- MAGIC
-- MAGIC We can see from the above that:
-- MAGIC 1. The header row is being extracted as a table row
-- MAGIC 1. All columns are being loaded as a single column
-- MAGIC 1. The file is pipe-delimited (**`|`**)
-- MAGIC 1. The final column appears to contain nested data that is being truncated

-- COMMAND ----------

-- MAGIC %md
-- MAGIC
-- MAGIC
-- MAGIC ## Registering Tables on External Data with Read Options
-- MAGIC
-- MAGIC While Spark will extract some self-describing data sources efficiently using default settings, many formats will require declaration of schema or other options.
-- MAGIC
-- MAGIC While there are many <a href="https://docs.databricks.com/spark/latest/spark-sql/language-manual/sql-ref-syntax-ddl-create-table-using.html" target="_blank">additional configurations</a> you can set while creating tables against external sources, the syntax below demonstrates the essentials required to extract data from most formats.
-- MAGIC
-- MAGIC <strong><code>
-- MAGIC CREATE TABLE table_identifier (col_name1 col_type1, ...)<br/>
-- MAGIC USING data_source<br/>
-- MAGIC OPTIONS (key1 = val1, key2 = val2, ...)<br/>
-- MAGIC LOCATION = path<br/>
-- MAGIC </code></strong>
-- MAGIC
-- MAGIC Note that options are passed with keys as unquoted text and values in quotes. Spark supports many <a href="https://docs.databricks.com/data/data-sources/index.html" target="_blank">data sources</a> with custom options, and additional systems may have unofficial support through external <a href="https://docs.databricks.com/libraries/index.html" target="_blank">libraries</a>. 
-- MAGIC
-- MAGIC **NOTE**: Depending on your workspace settings, you may need administrator assistance to load libraries and configure the requisite security settings for some data sources.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC > **⚠️ This section may be outdated.** In Unity Catalog, `CREATE TABLE ... USING ... LOCATION` creates an external table, which requires an external location and cannot be created on a path inside a managed Volume, so the cells below use a temporary view with the same `USING` and `OPTIONS` clauses instead. See the current documentation: [Unity Catalog volumes](https://docs.databricks.com/aws/en/volumes/).

-- COMMAND ----------

-- MAGIC %md
-- MAGIC
-- MAGIC The cell below demonstrates using Spark SQL DDL to create a view against an external CSV source, specifying:
-- MAGIC 1. The column names and types
-- MAGIC 1. The file format
-- MAGIC 1. The delimiter used to separate fields
-- MAGIC 1. The presence of a header
-- MAGIC 1. The path to where this data is stored

-- COMMAND ----------

CREATE OR REPLACE TEMPORARY VIEW sales_csv
  (order_id LONG, email STRING, transactions_timestamp LONG, total_item_quantity INTEGER, purchase_revenue_in_usd DOUBLE, unique_items INTEGER, items STRING)
USING CSV
OPTIONS (
  path = "/Volumes/workspace/dea_course/working/sales-csv",
  header = "true",
  delimiter = "|"
)

-- COMMAND ----------

-- MAGIC %md **NOTE:** To create a view against an external source in PySpark, you can wrap this SQL code with the **`spark.sql()`** function.

-- COMMAND ----------

-- MAGIC %python
-- MAGIC spark.sql(f"""
-- MAGIC CREATE OR REPLACE TEMPORARY VIEW sales_csv
-- MAGIC   (order_id LONG, email STRING, transactions_timestamp LONG, total_item_quantity INTEGER, purchase_revenue_in_usd DOUBLE, unique_items INTEGER, items STRING)
-- MAGIC USING CSV
-- MAGIC OPTIONS (
-- MAGIC   path = "{DA.paths.sales_csv}",
-- MAGIC   header = "true",
-- MAGIC   delimiter = "|"
-- MAGIC )
-- MAGIC """)

-- COMMAND ----------

-- MAGIC %md
-- MAGIC
-- MAGIC
-- MAGIC Note that no data has moved during view declaration. 
-- MAGIC
-- MAGIC Similar to when we directly queried our files and created a view, we are still just pointing to files stored in an external location.
-- MAGIC
-- MAGIC Run the following cell to confirm that data is now being loaded correctly.

-- COMMAND ----------

SELECT * FROM sales_csv

-- COMMAND ----------

SELECT COUNT(*) FROM sales_csv

-- COMMAND ----------

-- MAGIC %md
-- MAGIC
-- MAGIC
-- MAGIC All the metadata and options passed during the declaration are kept in the definition, ensuring that data in the location will always be read with these options. (A table registered in the metastore would persist them there; the temporary view keeps them for the current session.)
-- MAGIC
-- MAGIC **NOTE**: When working with CSVs as a data source, it's important to ensure that column order does not change if additional data files will be added to the source directory. Because the data format does not have strong schema enforcement, Spark will load columns and apply column names and data types in the order specified during declaration.
-- MAGIC
-- MAGIC Running **`DESCRIBE EXTENDED`** will show the metadata associated with the definition.

-- COMMAND ----------

DESCRIBE EXTENDED sales_csv

-- COMMAND ----------

-- MAGIC %md
-- MAGIC
-- MAGIC
-- MAGIC ## Reading Files with `read_files` and Loading Them into Delta Lake
-- MAGIC
-- MAGIC The table-valued function **`read_files`** is another way to read files from a Volume with options, without registering anything first. Options are passed as named arguments, and the schema is inferred unless you provide one.
-- MAGIC
-- MAGIC Because the source files are outside of Delta Lake, a common pattern is to extract the data once and load it into a Delta table with **`CREATE TABLE AS SELECT`** (CTAS). The Delta table is a managed table in our schema, so it gets all of the Lakehouse guarantees.

-- COMMAND ----------

SELECT * FROM read_files(
  "/Volumes/workspace/dea_course/working/sales-csv",
  format => "csv",
  header => true,
  delimiter => "|"
)

-- COMMAND ----------

CREATE OR REPLACE TABLE sales_delta AS
SELECT * FROM sales_csv;

SELECT COUNT(*) FROM sales_delta

-- COMMAND ----------

-- MAGIC %md
-- MAGIC
-- MAGIC
-- MAGIC ## Limits of Tables with External Data Sources
-- MAGIC
-- MAGIC If you've taken other courses on Databricks or reviewed any of our company literature, you may have heard about Delta Lake and the Lakehouse. Note that whenever we're defining tables or queries against external data sources, we **cannot** expect the performance guarantees associated with Delta Lake and Lakehouse.
-- MAGIC
-- MAGIC For example: while Delta Lake tables will guarantee that you always query the most recent version of your source data, tables registered against other data sources may represent older cached versions.
-- MAGIC
-- MAGIC The cell below executes some logic that we can think of as just representing an external system directly updating the files underlying our view.

-- COMMAND ----------

-- MAGIC %python
-- MAGIC (spark.read
-- MAGIC       .option("header", "true")
-- MAGIC       .option("delimiter", "|")
-- MAGIC       .csv(DA.paths.sales_csv)
-- MAGIC       .write.mode("append")
-- MAGIC       .format("csv")
-- MAGIC       .option("delimiter", "|")
-- MAGIC       .save(DA.paths.sales_csv, header="true"))

-- COMMAND ----------

-- MAGIC %md
-- MAGIC
-- MAGIC
-- MAGIC If we look at the current count of records in our view, the number we see may not reflect these newly inserted rows (400 original rows plus 400 appended rows).

-- COMMAND ----------

SELECT COUNT(*) FROM sales_csv

-- COMMAND ----------

-- MAGIC %md
-- MAGIC
-- MAGIC
-- MAGIC When Spark queries a data source like this, it can reuse a cached listing of the files and their data to provide optimal performance on subsequent queries. (Serverless compute analyzes queries at execution time, so, depending on timing, the count above may already include the new rows.)
-- MAGIC
-- MAGIC Our external data source is not configured to tell Spark that it should refresh this data. 
-- MAGIC
-- MAGIC On classic compute we **can** manually refresh the cache of our data by running the **`REFRESH TABLE`** command. This command is not supported on serverless compute; there, re-creating the view guarantees that the files are listed again.

-- COMMAND ----------

CREATE OR REPLACE TEMPORARY VIEW sales_csv
  (order_id LONG, email STRING, transactions_timestamp LONG, total_item_quantity INTEGER, purchase_revenue_in_usd DOUBLE, unique_items INTEGER, items STRING)
USING CSV
OPTIONS (
  path = "/Volumes/workspace/dea_course/working/sales-csv",
  header = "true",
  delimiter = "|"
)

-- COMMAND ----------

-- MAGIC %md
-- MAGIC
-- MAGIC
-- MAGIC Note that re-creating the view means that we'll need to rescan our original data source and pull all data back into memory. 
-- MAGIC
-- MAGIC For very large datasets, this may take a significant amount of time.

-- COMMAND ----------

SELECT COUNT(*) FROM sales_csv

-- COMMAND ----------

-- MAGIC %md
-- MAGIC
-- MAGIC The Delta table that we created with CTAS is a snapshot of the data at the time it was loaded, so it still has the original number of rows.

-- COMMAND ----------

SELECT COUNT(*) FROM sales_delta

-- COMMAND ----------

-- MAGIC %md
-- MAGIC
-- MAGIC
-- MAGIC ## Extracting Data from SQL Databases
-- MAGIC SQL databases are an extremely common data source, and Databricks has a standard JDBC driver for connecting with many flavors of SQL.
-- MAGIC
-- MAGIC The general syntax for creating these connections is:
-- MAGIC
-- MAGIC <strong><code>
-- MAGIC CREATE TABLE <jdbcTable><br/>
-- MAGIC USING JDBC<br/>
-- MAGIC OPTIONS (<br/>
-- MAGIC &nbsp; &nbsp; url = "jdbc:{databaseServerType}://{jdbcHostname}:{jdbcPort}",<br/>
-- MAGIC &nbsp; &nbsp; dbtable = "{jdbcDatabase}.table",<br/>
-- MAGIC &nbsp; &nbsp; user = "{jdbcUsername}",<br/>
-- MAGIC &nbsp; &nbsp; password = "{jdbcPassword}"<br/>
-- MAGIC )
-- MAGIC </code></strong>
-- MAGIC
-- MAGIC In the original version of this lesson, the code sample connected with <a href="https://www.sqlite.org/index.html" target="_blank">SQLite</a>, which uses a local file to store a database and doesn't require a port, username, or password.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC > **⚠️ This section may be outdated.** The SQLite example relied on a database file stored on the driver of a single-node cluster, which serverless compute does not have, and Free Edition restricts network access to external databases. The example below is **not executed**; it is only meant to show the syntax. See the current documentation: [Serverless compute limitations](https://docs.databricks.com/aws/en/compute/serverless/limitations) and [Free Edition limitations](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations).

-- COMMAND ----------

-- Example only (not executed): requires a reachable database server and credentials.
-- DROP TABLE IF EXISTS users_jdbc;
--
-- CREATE TABLE users_jdbc
-- USING JDBC
-- OPTIONS (
--   url = "jdbc:sqlite:/path/to/ecommerce.db",
--   dbtable = "users"
-- )
--
-- Once created, the table can be queried as if it were defined locally:
-- SELECT * FROM users_jdbc
--
-- DESCRIBE EXTENDED users_jdbc shows the schema captured from the external system; storage properties
-- (which would include the username and password associated with the connection) are automatically redacted,
-- and no data files are persisted locally.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC
-- MAGIC
-- MAGIC Note that some SQL systems such as data warehouses will have custom drivers. Spark will interact with various external databases differently, but the two basic approaches can be summarized as either:
-- MAGIC 1. Moving the entire source table(s) to Databricks and then executing logic on the currently active compute
-- MAGIC 1. Pushing down the query to the external SQL database and only transferring the results back to Databricks
-- MAGIC
-- MAGIC In either case, working with very large datasets in external SQL databases can incur significant overhead because of either:
-- MAGIC 1. Network transfer latency associated with moving all data over the public internet
-- MAGIC 1. Execution of query logic in source systems not optimized for big data queries

-- COMMAND ----------

-- MAGIC %md
-- MAGIC
-- MAGIC  
-- MAGIC Run the following cell to delete the tables and files associated with this lesson.

-- COMMAND ----------

-- MAGIC %python
-- MAGIC DA.cleanup()

-- COMMAND ----------

-- MAGIC %md-sandbox
-- MAGIC &copy; 2023 Databricks, Inc. All rights reserved.<br/>
-- MAGIC Apache, Apache Spark, Spark and the Spark logo are trademarks of the <a href="https://www.apache.org/">Apache Software Foundation</a>.<br/>
-- MAGIC <br/>
-- MAGIC <a href="https://databricks.com/privacy-policy">Privacy Policy</a> | <a href="https://databricks.com/terms-of-use">Terms of Use</a> | <a href="https://help.databricks.com/">Support</a>
