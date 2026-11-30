# Databricks notebook source
# MAGIC %md-sandbox
# MAGIC
# MAGIC <div style="text-align: center; line-height: 0; padding-top: 9px;">
# MAGIC   <img src="https://databricks.com/wp-content/uploads/2018/03/db-academy-rgb-1200px.png" alt="Databricks Learning" style="width: 600px">
# MAGIC </div>

# COMMAND ----------

# MAGIC %md # Query Optimization
# MAGIC
# MAGIC We'll explore query plans and optimizations for several examples including logical optimizations and exanples with and without predicate pushdown.
# MAGIC
# MAGIC ##### Objectives
# MAGIC 1. Logical optimizations
# MAGIC 1. Predicate pushdown
# MAGIC 1. No predicate pushdown
# MAGIC
# MAGIC ##### Methods 
# MAGIC - <a href="https://spark.apache.org/docs/3.1.3/api/python/reference/api/pyspark.sql.DataFrame.explain.html#pyspark.sql.DataFrame.explain" target="_blank">DataFrame</a>: **`explain`**, **`cache`**, **`unpersist`**

# COMMAND ----------

# MAGIC %md
# MAGIC > **Serverless version:** the original lesson also used the Spark UI and a JDBC read from a PostgreSQL server hosted by Databricks Academy. Neither is available on serverless compute / Databricks Free Edition, so this lesson uses **`explain`** and the Delta table **`events`** (created from synthetic data, 16,906 rows) instead. Because the engine and the data differ, the plans you see can look different from the ones described in the original course.
# MAGIC
# MAGIC > **⚠️ This section may be outdated.** Serverless compute has no Spark UI and no Spark logs; to inspect how a query ran (operators, rows read, time spent) use the query profile instead. See the current documentation: [Query profile](https://docs.databricks.com/aws/en/sql/user/queries/query-profile) and [Serverless compute limitations](https://docs.databricks.com/aws/en/compute/serverless/limitations).
# MAGIC
# MAGIC Tuning knobs from classic Spark are also handled for you: [adaptive query execution](https://docs.databricks.com/aws/en/optimizations/aqe) is enabled by default, and **`spark.sql.shuffle.partitions`** defaults to **`auto`** on serverless compute (see [Spark configuration properties for serverless](https://docs.databricks.com/aws/en/spark/conf)), so you normally do not tune the number of shuffle partitions yourself.

# COMMAND ----------

# MAGIC %md Let’s run our set up cell, and get our initial DataFrame stored in the variable **`df`**. Displaying this DataFrame shows us events data.

# COMMAND ----------

# MAGIC %run ./Includes/Classroom-Setup-00.13

# COMMAND ----------

df = spark.read.table("events")
display(df)

# COMMAND ----------

# MAGIC %md ### Logical Optimization
# MAGIC
# MAGIC **`explain(..)`** prints the query plans, optionally formatted by a given explain mode. Compare the following logical plan & physical plan, noting how Catalyst handled the multiple **`filter`** transformations.

# COMMAND ----------

from pyspark.sql.functions import col

limit_events_df = (df
                   .filter(col("event_name") != "reviews")
                   .filter(col("event_name") != "checkout")
                   .filter(col("event_name") != "register")
                   .filter(col("event_name") != "email_coupon")
                   .filter(col("event_name") != "cc_info")
                   .filter(col("event_name") != "delivery")
                   .filter(col("event_name") != "shipping_info")
                   .filter(col("event_name") != "press")
                  )

limit_events_df.explain(True)

# COMMAND ----------

# MAGIC %md
# MAGIC Of course, we could have written the query originally using a single **`filter`** condition ourselves. Compare the previous and following query plans.

# COMMAND ----------

better_df = (df
             .filter((col("event_name").isNotNull()) &
                     (col("event_name") != "reviews") &
                     (col("event_name") != "checkout") &
                     (col("event_name") != "register") &
                     (col("event_name") != "email_coupon") &
                     (col("event_name") != "cc_info") &
                     (col("event_name") != "delivery") &
                     (col("event_name") != "shipping_info") &
                     (col("event_name") != "press"))
            )

better_df.explain(True)

# COMMAND ----------

# MAGIC %md
# MAGIC Of course, we wouldn't write the following code intentionally, but in a long, complex query you might not notice the duplicate filter conditions. Let's see what Catalyst does with this query.

# COMMAND ----------

stupid_df = (df
             .filter(col("event_name") != "finalize")
             .filter(col("event_name") != "finalize")
             .filter(col("event_name") != "finalize")
             .filter(col("event_name") != "finalize")
             .filter(col("event_name") != "finalize")
            )

stupid_df.explain(True)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Caching
# MAGIC
# MAGIC By default the data of a DataFrame is present on the compute only while it is being processed during a query -- it is not automatically persisted afterwards. (Spark is a data processing engine, not a data storage system.) You can explicity request Spark to persist a DataFrame by invoking its **`cache`** method.
# MAGIC
# MAGIC If you do cache a DataFrame, you should always explictly evict it from cache by invoking **`unpersist`** when you no longer need it.
# MAGIC
# MAGIC <img src="https://files.training.databricks.com/images/icon_best_32.png" alt="Best Practice"> Caching a DataFrame can be appropriate if you are certain that you will use the same DataFrame multiple times, as in:
# MAGIC
# MAGIC - Exploratory data analysis
# MAGIC - Machine learning model training
# MAGIC
# MAGIC <img src="https://files.training.databricks.com/images/icon_warn_32.png" alt="Warning"> Aside from those use cases, you should **not** cache DataFrames because it is likely that you'll *degrade* the performance of your application.
# MAGIC
# MAGIC - Caching consumes cluster resources that could otherwise be used for task execution
# MAGIC - Caching can prevent Spark from performing query optimizations, as shown in the next example

# COMMAND ----------

# MAGIC %md
# MAGIC > **⚠️ This section may be outdated.** On serverless compute **`cache()`** works differently from classic Spark: it computes the DataFrame immediately and stores the result as a snapshot for your session, only DataFrames derived from the cached one read that snapshot, and **`unpersist()`** destroys the DataFrame. The feature is in Public Preview and needs serverless environment version 5 or above; **`CACHE TABLE`** and the **`spark.catalog`** cache methods are not supported. See the current documentation: [Cache DataFrames on serverless compute](https://docs.databricks.com/aws/en/compute/serverless/dataframe-cache).

# COMMAND ----------

# MAGIC %md ### Predicate Pushdown
# MAGIC
# MAGIC Here is an example reading from a Delta table, where Catalyst determines that *predicate pushdown* can take place.
# MAGIC
# MAGIC > **⚠️ This section may be outdated.** The original lesson read a table from an external PostgreSQL database over JDBC. Databricks Free Edition restricts outbound internet access to a limited set of trusted domains, so that Databricks Academy database cannot be reached from serverless compute; a Delta table is used instead (the optimizer pushes filters down to Delta scans as well). See the current documentation: [Databricks Free Edition limitations](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations).

# COMMAND ----------

pp_df = (spark
         .read
         .table("events")
         .filter(col("device") == "macOS")   # Filter the data by device
        )

pp_df.explain(True)

# COMMAND ----------

# MAGIC %md Note that the filter on **`device`** is listed in the scan of the **`events`** table (look for the **`PushedFilters`** or **`DataFilters`** entries of the scan node; the exact names depend on the engine). The filter condition is handled by the table scan itself, so only the matching records are passed on to the rest of the query. This can greatly reduce the amount of data that Spark needs to process.

# COMMAND ----------

# MAGIC %md ### No Predicate Pushdown
# MAGIC
# MAGIC In comparison, caching the data before filtering eliminates the possibility for the predicate push down.

# COMMAND ----------

cached_df = spark.read.table("events")

try:
    cached_df.cache()
except Exception as e:
    print(f"DataFrame caching is not available on this compute, so the plan below is not cached: {e}")

filtered_df = cached_df.filter(col("device") == "macOS")

filtered_df.explain(True)

# COMMAND ----------

# MAGIC %md In the previous example the filter was part of the table **Scan**. Here the plan reads the **cached** data, and the **Filter** is applied afterwards to that cached copy. On classic compute you would see an **InMemoryTableScan** followed by a **Filter**; on serverless compute the plan reads the snapshot that **`cache()`** materialized.
# MAGIC
# MAGIC This means Spark had to read ALL the data from the table and cache it, and then scan the cached copy to find the records matching the filter condition. (This is also why the serverless documentation recommends caching the result of expensive work, such as joins and aggregations, rather than a plain table read.)

# COMMAND ----------

# MAGIC %md
# MAGIC Remember to clean up after ourselves! On serverless compute **`unpersist`** also destroys the DataFrame, so **`cached_df`** and **`filtered_df`** cannot be used after this cell.

# COMMAND ----------

cached_df.unpersist()

# COMMAND ----------

# MAGIC %md ### Clean up classroom

# COMMAND ----------

DA.cleanup()

# COMMAND ----------

# MAGIC %md-sandbox
# MAGIC &copy; 2023 Databricks, Inc. All rights reserved.<br/>
# MAGIC Apache, Apache Spark, Spark and the Spark logo are trademarks of the <a href="https://www.apache.org/">Apache Software Foundation</a>.<br/>
# MAGIC <br/>
# MAGIC <a href="https://databricks.com/privacy-policy">Privacy Policy</a> | <a href="https://databricks.com/terms-of-use">Terms of Use</a> | <a href="https://help.databricks.com/">Support</a>