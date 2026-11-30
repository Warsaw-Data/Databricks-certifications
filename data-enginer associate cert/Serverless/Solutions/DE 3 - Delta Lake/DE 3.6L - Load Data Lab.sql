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
-- MAGIC # Load Data Lab
-- MAGIC
-- MAGIC In this lab, you will load data into new and existing Delta tables.
-- MAGIC
-- MAGIC ## Learning Objectives
-- MAGIC By the end of this lab, you should be able to:
-- MAGIC - Create an empty Delta table with a provided schema
-- MAGIC - Insert records from an existing table into a Delta table
-- MAGIC - Use a CTAS statement to create a Delta table from files

-- COMMAND ----------

-- MAGIC %md
-- MAGIC > **Serverless version:** the Kafka data is synthetic (it has the same schema and the same 2,252 records as the original lab data, but the values differ). The source files are read through the temporary view **`events_json`** (instead of a table) created by the setup script, because Unity Catalog does not allow tables on top of Volume paths. The checks of the original lab are plain Python assertions.

-- COMMAND ----------

-- MAGIC %md 
-- MAGIC
-- MAGIC
-- MAGIC ## Run Setup
-- MAGIC
-- MAGIC Run the following cell to configure variables and datasets for this lesson.

-- COMMAND ----------

-- MAGIC %run ./Includes/Classroom-Setup-03.6L

-- COMMAND ----------

-- MAGIC %md 
-- MAGIC
-- MAGIC
-- MAGIC ## Data Overview
-- MAGIC
-- MAGIC We will work with a sample of raw Kafka data written as JSON files. 
-- MAGIC
-- MAGIC Each file contains all records consumed during a 5-second interval, stored with the full Kafka schema as a multiple-record JSON file. 
-- MAGIC
-- MAGIC The schema for the table:
-- MAGIC
-- MAGIC | field  | type | description |
-- MAGIC | ------ | ---- | ----------- |
-- MAGIC | key    | BINARY | The **`user_id`** field is used as the key; this is a unique alphanumeric field that corresponds to session/cookie information |
-- MAGIC | offset | LONG | This is a unique value, monotonically increasing for each partition |
-- MAGIC | partition | INTEGER | Our current Kafka implementation uses only 2 partitions (0 and 1) |
-- MAGIC | timestamp | LONG    | This timestamp is recorded as milliseconds since epoch, and represents the time at which the producer appends a record to a partition |
-- MAGIC | topic | STRING | While the Kafka service hosts multiple topics, only those records from the **`clickstream`** topic are included here |
-- MAGIC | value | BINARY | This is the full data payload (to be discussed later), sent as JSON |

-- COMMAND ----------

-- MAGIC %md 
-- MAGIC ## Define Schema for Empty Delta Table
-- MAGIC Create an empty managed Delta table named **`events_raw`** using the same schema.

-- COMMAND ----------

-- ANSWER
CREATE OR REPLACE TABLE events_raw
  (key BINARY, offset BIGINT, partition INT, timestamp BIGINT, topic STRING, value BINARY);

-- COMMAND ----------

-- MAGIC %md 
-- MAGIC
-- MAGIC
-- MAGIC
-- MAGIC Run the cell below to confirm the table was created correctly.

-- COMMAND ----------

-- MAGIC %python
-- MAGIC assert spark.catalog.tableExists("events_raw"), "Create the table \"events_raw\""
-- MAGIC events_raw_df = spark.table("events_raw")
-- MAGIC assert events_raw_df.count() == 0, "The table should have 0 records"
-- MAGIC
-- MAGIC expected_types = {"key": "BinaryType", "offset": "LongType", "partition": "IntegerType",
-- MAGIC                   "timestamp": "LongType", "topic": "StringType", "value": "BinaryType"}
-- MAGIC actual_types = {field.name: type(field.dataType).__name__ for field in events_raw_df.schema.fields}
-- MAGIC for column, data_type in expected_types.items():
-- MAGIC     assert actual_types.get(column) == data_type, f"The column `{column}` should have the type {data_type}, found: {actual_types.get(column)}"
-- MAGIC
-- MAGIC print("All tests passed: the table \"events_raw\" exists, is empty and has the expected schema")

-- COMMAND ----------

-- MAGIC %md 
-- MAGIC
-- MAGIC ## Insert Raw Events Into Delta Table
-- MAGIC
-- MAGIC Once the extracted data and Delta table are ready, insert the JSON records from the **`events_json`** view into the new **`events_raw`** Delta table.

-- COMMAND ----------

-- ANSWER
INSERT INTO events_raw
SELECT * FROM events_json

-- COMMAND ----------

-- MAGIC %md 
-- MAGIC
-- MAGIC
-- MAGIC Manually review the table contents to ensure data was written as expected.

-- COMMAND ----------

-- ANSWER
SELECT * FROM events_raw

-- COMMAND ----------

-- MAGIC %md 
-- MAGIC
-- MAGIC
-- MAGIC
-- MAGIC Run the cell below to confirm the data has been loaded correctly.

-- COMMAND ----------

-- MAGIC %python
-- MAGIC from pyspark.sql import functions as F
-- MAGIC
-- MAGIC assert spark.catalog.tableExists("events_raw"), "Create the table \"events_raw\""
-- MAGIC events_raw_df = spark.table("events_raw")
-- MAGIC assert events_raw_df.count() == 2252, "The table should have 2252 records"
-- MAGIC
-- MAGIC first_five = [r["timestamp"] for r in events_raw_df.orderBy(F.col("timestamp").asc()).limit(5).collect()]
-- MAGIC assert first_five == [1593879303631, 1593879304224, 1593879305465, 1593879305482, 1593879305746], f"First 5 values are not correct: {first_five}"
-- MAGIC
-- MAGIC last_five = [r["timestamp"] for r in events_raw_df.orderBy(F.col("timestamp").desc()).limit(5).collect()]
-- MAGIC assert last_five == [1593881096290, 1593881095799, 1593881093452, 1593881093394, 1593881092076], f"Last 5 values are not correct: {last_five}"
-- MAGIC
-- MAGIC print("All tests passed: the table \"events_raw\" has 2252 records and the expected first and last timestamps")

-- COMMAND ----------

-- MAGIC %md 
-- MAGIC
-- MAGIC ## Create a Delta Table From Query Results
-- MAGIC
-- MAGIC In addition to new events data, let's also load a small lookup table that provides product details that we'll use later in the course.
-- MAGIC Use a CTAS statement to create a managed Delta table named **`item_lookup`** that extracts data from the parquet directory provided below. 

-- COMMAND ----------

-- ANSWER
CREATE OR REPLACE TABLE item_lookup
AS SELECT * FROM parquet.`/Volumes/workspace/dea_datasets/course/ecommerce/raw/item-lookup`

-- COMMAND ----------

-- MAGIC %md 
-- MAGIC
-- MAGIC
-- MAGIC
-- MAGIC Run the cell below to confirm the lookup table has been loaded correctly.

-- COMMAND ----------

-- MAGIC %python
-- MAGIC assert spark.catalog.tableExists("item_lookup"), "Create the table \"item_lookup\""
-- MAGIC item_lookup_df = spark.table("item_lookup")
-- MAGIC
-- MAGIC actual_values = [r["item_id"] for r in item_lookup_df.collect()]
-- MAGIC expected_values = ['M_PREM_Q','M_STAN_F','M_PREM_F','M_PREM_T','M_PREM_K','P_DOWN_S','M_STAN_Q','M_STAN_K','M_STAN_T','P_FOAM_S','P_FOAM_K','P_DOWN_K']
-- MAGIC assert sorted(actual_values) == sorted(expected_values), f"The table should contain the 12 expected item IDs, found: {sorted(actual_values)}"
-- MAGIC
-- MAGIC print("All tests passed: the table \"item_lookup\" contains the 12 expected item IDs")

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
