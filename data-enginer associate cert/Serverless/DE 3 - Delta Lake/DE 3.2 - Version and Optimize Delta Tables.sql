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
-- MAGIC # Versioning, Optimization, Vacuuming in Delta Lake
-- MAGIC
-- MAGIC Now that you feel comfortable performing basic data tasks with Delta Lake, we can discuss a few features unique to Delta Lake.
-- MAGIC
-- MAGIC Note that while some of the keywords used here aren't part of standard ANSI SQL, all Delta Lake operations can be run on Databricks using SQL
-- MAGIC
-- MAGIC ## Learning Objectives
-- MAGIC By the end of this lesson, you should be able to:
-- MAGIC * Use **`OPTIMIZE`** to compact small files
-- MAGIC * Use **`ZORDER`** to index tables
-- MAGIC * Describe how Delta Lake stores data files and the transaction log
-- MAGIC * Review a history of table transactions
-- MAGIC * Query and roll back to previous table version
-- MAGIC * Clean up stale data files with **`VACUUM`**
-- MAGIC
-- MAGIC **Resources**
-- MAGIC * <a href="https://docs.databricks.com/aws/en/sql/language-manual/delta-optimize" target="_blank">Delta Optimize - Databricks Docs</a>
-- MAGIC * <a href="https://docs.databricks.com/aws/en/sql/language-manual/delta-vacuum" target="_blank">Delta Vacuum - Databricks Docs</a>
-- MAGIC * <a href="https://docs.databricks.com/aws/en/tables/history" target="_blank">Work with table history</a>

-- COMMAND ----------

-- MAGIC %md
-- MAGIC > **Serverless version:** the tables of this lesson are Unity Catalog **managed tables**, whose storage directory cannot be listed with **`dbutils.fs`**. Instead of browsing the Delta Lake files, the lesson uses **`DESCRIBE DETAIL`** (number of files) and **`DESCRIBE HISTORY`** (file metrics of every transaction). Serverless compute cannot turn off the **`VACUUM`** retention check, so **`VACUUM`** is demonstrated with the default retention; an optional guarded cell shows a shorter retention.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC
-- MAGIC
-- MAGIC ## Run Setup
-- MAGIC The first thing we're going to do is run a setup script. It clears out previous runs of this lesson and selects the schema **`workspace.dea_course`** that is used for the tables of this lesson.

-- COMMAND ----------

-- MAGIC %run ./Includes/Classroom-Setup-03.2 

-- COMMAND ----------

-- MAGIC %md
-- MAGIC
-- MAGIC
-- MAGIC ## Creating a Delta Table with History
-- MAGIC
-- MAGIC As you're waiting for this query to run, see if you can identify the total number of transactions being executed.

-- COMMAND ----------

CREATE TABLE students
  (id INT, name STRING, value DOUBLE);
  
INSERT INTO students VALUES (1, "Yve", 1.0);
INSERT INTO students VALUES (2, "Omar", 2.5);
INSERT INTO students VALUES (3, "Elia", 3.3);

INSERT INTO students
VALUES 
  (4, "Ted", 4.7),
  (5, "Tiffany", 5.5),
  (6, "Vini", 6.3);
  
UPDATE students 
SET value = value + 1
WHERE name LIKE "T%";

DELETE FROM students 
WHERE value > 6;

CREATE OR REPLACE TEMP VIEW updates(id, name, value, type) AS VALUES
  (2, "Omar", 15.2, "update"),
  (3, "", null, "delete"),
  (7, "Blue", 7.7, "insert"),
  (11, "Diya", 8.8, "update");
  
MERGE INTO students b
USING updates u
ON b.id=u.id
WHEN MATCHED AND u.type = "update"
  THEN UPDATE SET *
WHEN MATCHED AND u.type = "delete"
  THEN DELETE
WHEN NOT MATCHED AND u.type = "insert"
  THEN INSERT *;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC
-- MAGIC
-- MAGIC ## Examine Table Details
-- MAGIC
-- MAGIC Databricks uses Unity Catalog by default to register catalogs, schemas, tables, and views.
-- MAGIC
-- MAGIC Using **`DESCRIBE EXTENDED`** allows us to see important metadata about our table.

-- COMMAND ----------

DESCRIBE EXTENDED students

-- COMMAND ----------

-- MAGIC %md
-- MAGIC
-- MAGIC
-- MAGIC **`DESCRIBE DETAIL`** is another command that allows us to explore table metadata.

-- COMMAND ----------

DESCRIBE DETAIL students

-- COMMAND ----------

-- MAGIC %md
-- MAGIC
-- MAGIC
-- MAGIC Note the **`location`** field.
-- MAGIC
-- MAGIC While we've so far been thinking about our table as just a relational entity within a schema, a Delta Lake table is actually backed by a collection of files stored in cloud object storage. For a Unity Catalog managed table this location is chosen and protected by Unity Catalog, so we cannot browse it from the notebook.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC
-- MAGIC
-- MAGIC ## Explore the Delta Lake Transaction Log
-- MAGIC
-- MAGIC The directory of a Delta Lake table contains a number of Parquet data files and a directory named **`_delta_log`**.
-- MAGIC
-- MAGIC Records in Delta Lake tables are stored as data in Parquet files.
-- MAGIC
-- MAGIC Transactions to Delta Lake tables are recorded in the **`_delta_log`**: every transaction results in a new JSON file written to the transaction log.
-- MAGIC
-- MAGIC **NOTE**: In the original lesson we listed these files with a Databricks Utilities function. The files of a managed table are not accessible from a notebook, so we read the same information from the table history, which Delta Lake builds from the transaction log. It's not important right now to know everything about these files to work with Delta Lake, but it will help you gain a greater appreciation for how the technology is implemented.

-- COMMAND ----------

-- MAGIC %python
-- MAGIC display(spark.sql("DESCRIBE HISTORY students").select("version", "timestamp", "operation").orderBy("version"))

-- COMMAND ----------

-- MAGIC %md
-- MAGIC
-- MAGIC
-- MAGIC Each row corresponds to one transaction (one JSON file in the log). Here, we can see that there are 8 total transactions against this table: versions 0 to 7 (Delta Lake is 0 indexed).

-- COMMAND ----------

-- MAGIC %md
-- MAGIC
-- MAGIC
-- MAGIC ## Reasoning about Data Files
-- MAGIC
-- MAGIC We just made many transactions for what is obviously a very small table.
-- MAGIC
-- MAGIC **`DESCRIBE DETAIL`** allows us to see some other details about our Delta table, including the number of files.

-- COMMAND ----------

DESCRIBE DETAIL students

-- COMMAND ----------

-- MAGIC %md
-- MAGIC
-- MAGIC
-- MAGIC Here we see how many data files our table currently contains in its present version (the exact number depends on the table features that are enabled, for example deletion vectors). The table was written to many times, so more data files were created along the way than the table needs now. What happened to all the other Parquet files?
-- MAGIC
-- MAGIC Rather than overwriting or immediately deleting files containing changed data, Delta Lake uses the transaction log to indicate whether or not files are valid in a current version of the table.
-- MAGIC
-- MAGIC Here, we'll look at the transaction log entry corresponding to the **`MERGE`** statement above (version 7), where records were inserted, updated, and deleted.

-- COMMAND ----------

-- MAGIC %python
-- MAGIC display(spark.sql("DESCRIBE HISTORY students").where("version = 7").select("version", "operation", "operationParameters", "operationMetrics"))

-- COMMAND ----------

-- MAGIC %md
-- MAGIC
-- MAGIC
-- MAGIC The **`operationMetrics`** column tells us how many files were added to our table and how many files no longer should be included in our table by this transaction (in the transaction log these are the **`add`** and **`remove`** actions).
-- MAGIC
-- MAGIC When we query a Delta Lake table, the query engine uses the transaction logs to resolve all the files that are valid in the current version, and ignores all other data files.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC > **⚠️ This section may be outdated.** Databricks now recommends liquid clustering (**`CLUSTER BY`**) instead of partitioning and **`ZORDER`** for new tables, and predictive optimization can run **`OPTIMIZE`** and **`VACUUM`** automatically for Unity Catalog managed tables. **`OPTIMIZE ... ZORDER BY`** is still valid for tables without liquid clustering. See the current documentation: [Use liquid clustering for tables](https://docs.databricks.com/aws/en/tables/clustering) and [Predictive optimization](https://docs.databricks.com/aws/en/optimizations/predictive-optimization).

-- COMMAND ----------

-- MAGIC %md
-- MAGIC
-- MAGIC
-- MAGIC ## Compacting Small Files and Indexing
-- MAGIC
-- MAGIC Small files can occur for a variety of reasons; in our case, we performed a number of operations where only one or several records were inserted.
-- MAGIC
-- MAGIC Files will be combined toward an optimal size (scaled based on the size of the table) by using the **`OPTIMIZE`** command.
-- MAGIC
-- MAGIC **`OPTIMIZE`** will replace existing data files by combining records and rewriting the results.
-- MAGIC
-- MAGIC When executing **`OPTIMIZE`**, users can optionally specify one or several fields for **`ZORDER`** indexing. While the specific math of Z-order is unimportant, it speeds up data retrieval when filtering on provided fields by colocating data with similar values within data files.

-- COMMAND ----------

OPTIMIZE students
ZORDER BY id

-- COMMAND ----------

-- MAGIC %md
-- MAGIC
-- MAGIC
-- MAGIC Given how small our data is, **`ZORDER`** does not provide any benefit, but we can see all of the metrics that result from this operation.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC
-- MAGIC
-- MAGIC ## Reviewing Delta Lake Transactions
-- MAGIC
-- MAGIC Because all changes to the Delta Lake table are stored in the transaction log, we can easily review the <a href="https://docs.databricks.com/aws/en/sql/language-manual/delta-describe-history" target="_blank">table history</a>.

-- COMMAND ----------

DESCRIBE HISTORY students

-- COMMAND ----------

-- MAGIC %md
-- MAGIC
-- MAGIC
-- MAGIC As expected, **`OPTIMIZE`** created another version of our table, meaning that version 8 is our most current version (if your history shows different version numbers, for example because of automatic maintenance, use the numbers from your own history in the following cells).
-- MAGIC
-- MAGIC Remember all of those extra data files that had been marked as removed in our transaction log? These provide us with the ability to query previous versions of our table.
-- MAGIC
-- MAGIC These time travel queries can be performed by specifying either the integer version or a timestamp.
-- MAGIC
-- MAGIC **NOTE**: In most cases, you'll use a timestamp to recreate data at a time of interest. For our demo we'll use version, as this is deterministic (whereas you may be running this demo at any time in the future).

-- COMMAND ----------

SELECT * 
FROM students VERSION AS OF 3

-- COMMAND ----------

-- MAGIC %md
-- MAGIC
-- MAGIC
-- MAGIC The same version can be queried with a timestamp. The following cell looks up the time at which version 3 was committed and queries the table **`TIMESTAMP AS OF`** that time.

-- COMMAND ----------

-- MAGIC %python
-- MAGIC version_3_time = spark.sql("DESCRIBE HISTORY students").where("version = 3").first()["timestamp"]
-- MAGIC display(spark.sql(f"SELECT * FROM students TIMESTAMP AS OF '{version_3_time}'"))

-- COMMAND ----------

-- MAGIC %md
-- MAGIC
-- MAGIC
-- MAGIC What's important to note about time travel is that we're not recreating a previous state of the table by undoing transactions against our current version; rather, we're just querying all those data files that were indicated as valid as of the specified version.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC
-- MAGIC
-- MAGIC ## Rollback Versions
-- MAGIC
-- MAGIC Suppose you're typing up query to manually delete some records from a table and you accidentally execute this query in the following state.

-- COMMAND ----------

DELETE FROM students

-- COMMAND ----------

-- MAGIC %md
-- MAGIC
-- MAGIC
-- MAGIC Note that when all the rows of a table are deleted, Delta Lake can do this by only removing the data files from the transaction log instead of rewriting them; depending on the runtime the number of affected rows is therefore reported as the row count or as **`-1`** (an entire directory of data has been removed).
-- MAGIC
-- MAGIC Let's confirm this below.

-- COMMAND ----------

SELECT * FROM students

-- COMMAND ----------

-- MAGIC %md
-- MAGIC
-- MAGIC
-- MAGIC Deleting all the records in your table is probably not a desired outcome. Luckily, we can simply rollback this commit.

-- COMMAND ----------

RESTORE TABLE students TO VERSION AS OF 8 

-- COMMAND ----------

-- MAGIC %md
-- MAGIC
-- MAGIC
-- MAGIC Note that a **`RESTORE`** <a href="https://docs.databricks.com/aws/en/sql/language-manual/delta-restore" target="_blank">command</a> is recorded as a transaction; you won't be able to completely hide the fact that you accidentally deleted all the records in the table, but you will be able to undo the operation and bring your table back to a desired state.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC > **⚠️ This section may be outdated.** The original lesson set **`spark.databricks.delta.retentionDurationCheck.enabled`** to **`false`** and ran **`VACUUM ... RETAIN 0 HOURS`**. Serverless compute does not allow setting this Spark property, so the lesson uses the default retention. For Unity Catalog managed tables with predictive optimization, **`VACUUM`** also runs automatically. See the current documentation: [Remove unused data files with vacuum](https://docs.databricks.com/aws/en/tables/operations/vacuum).

-- COMMAND ----------

-- MAGIC %md
-- MAGIC
-- MAGIC
-- MAGIC ## Cleaning Up Stale Files
-- MAGIC
-- MAGIC Databricks will automatically clean up stale log files (> 30 days by default) in Delta Lake tables.
-- MAGIC Each time a checkpoint is written, Databricks automatically cleans up log entries older than this retention interval.
-- MAGIC
-- MAGIC While Delta Lake versioning and time travel are great for querying recent versions and rolling back queries, keeping the data files for all versions of large production tables around indefinitely is very expensive (and can lead to compliance issues if PII is present).
-- MAGIC
-- MAGIC If you wish to manually purge old data files, this can be performed with the **`VACUUM`** operation.
-- MAGIC
-- MAGIC By default, **`VACUUM`** will prevent you from deleting files less than 7 days old, just to ensure that no long-running operations are still referencing any of the files to be deleted. If you run **`VACUUM`** on a Delta table, you lose the ability time travel back to a version older than the specified data retention period.
-- MAGIC
-- MAGIC First, use the **`DRY RUN`** version of vacuum to print out all files that would be deleted with the default retention of 7 days:

-- COMMAND ----------

VACUUM students DRY RUN

-- COMMAND ----------

-- MAGIC %md
-- MAGIC
-- MAGIC
-- MAGIC The list is empty: all the data files that are no longer part of the current version were removed from the table only minutes ago, which is less than the retention period of 7 days, so **`VACUUM`** would not delete any of them yet. Running it is therefore safe, and all previous versions remain available for time travel.

-- COMMAND ----------

VACUUM students

-- COMMAND ----------

SELECT * 
FROM students VERSION AS OF 3

-- COMMAND ----------

-- MAGIC %md
-- MAGIC
-- MAGIC
-- MAGIC In the original lesson, Databricks executed code that specified a retention of **`0 HOURS`**. This is simply to demonstrate the feature and is not typically done in production. It required turning off the check that prevents premature deletion of data files with the Spark property **`spark.databricks.delta.retentionDurationCheck.enabled`**, which cannot be changed on serverless compute.
-- MAGIC
-- MAGIC In current Databricks Runtime versions the retention of removed files is controlled by the **`delta.deletedFileRetentionDuration`** table property (see the [VACUUM documentation](https://docs.databricks.com/aws/en/tables/operations/vacuum)), so for a throw-away demo table a short retention can instead be configured on the table itself. The following **optional** cell does this, previews the files to delete (**`DRY RUN`**) and then permanently deletes them. If your workspace does not allow it, the cell prints the reason instead of failing.
-- MAGIC
-- MAGIC **NOTE**: By running **`VACUUM`** and deleting the files listed by the dry run, we will permanently remove access to versions of the table that require these files to materialize. Never do this on a production table.

-- COMMAND ----------

-- MAGIC %python
-- MAGIC try:
-- MAGIC     spark.sql("ALTER TABLE students SET TBLPROPERTIES ('delta.deletedFileRetentionDuration' = 'interval 0 hours')")
-- MAGIC     display(spark.sql("VACUUM students RETAIN 0 HOURS DRY RUN"))
-- MAGIC     display(spark.sql("VACUUM students RETAIN 0 HOURS"))
-- MAGIC except Exception as e:
-- MAGIC     print(f"SKIPPED (not permitted here): {str(e).strip().splitlines()[0]}")

-- COMMAND ----------

-- MAGIC %md
-- MAGIC
-- MAGIC
-- MAGIC The current version of the table is not affected, but the stale files of the older versions are gone. If the previous cell was successful, querying an older version now fails:

-- COMMAND ----------

-- MAGIC %python
-- MAGIC display(spark.sql("SELECT * FROM students"))
-- MAGIC try:
-- MAGIC     display(spark.sql("SELECT * FROM students VERSION AS OF 3"))
-- MAGIC     print("Version 3 can still be read: the stale files were not deleted.")
-- MAGIC except Exception as e:
-- MAGIC     print(f"Version 3 can no longer be read: {str(e).strip().splitlines()[0]}")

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
