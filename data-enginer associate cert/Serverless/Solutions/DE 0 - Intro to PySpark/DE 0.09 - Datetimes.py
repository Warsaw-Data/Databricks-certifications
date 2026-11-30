# Databricks notebook source
# MAGIC %md-sandbox
# MAGIC
# MAGIC <div style="text-align: center; line-height: 0; padding-top: 9px;">
# MAGIC   <img src="https://databricks.com/wp-content/uploads/2018/03/db-academy-rgb-1200px.png" alt="Databricks Learning" style="width: 600px">
# MAGIC </div>

# COMMAND ----------

# MAGIC %md
# MAGIC # Datetime Functions
# MAGIC
# MAGIC ##### Objectives
# MAGIC 1. Cast to timestamp
# MAGIC 2. Format datetimes
# MAGIC 3. Extract from timestamp
# MAGIC 4. Convert to date
# MAGIC 5. Manipulate datetimes
# MAGIC
# MAGIC ##### Methods
# MAGIC - <a href="https://spark.apache.org/docs/latest/api/python/reference/pyspark.sql/column.html" target="_blank">Column</a>: **`cast`**
# MAGIC - <a href="https://spark.apache.org/docs/latest/api/python/reference/pyspark.sql/functions.html#datetime-functions" target="_blank">Built-In Functions</a>: **`date_format`**, **`to_date`**, **`date_add`**, **`year`**, **`month`**, **`dayofweek`**, **`minute`**, **`second`**

# COMMAND ----------

# MAGIC %md
# MAGIC > **Serverless version:** serverless compute differs from the classic cluster used in the original course in two ways that matter for datetimes:
# MAGIC > - **ANSI mode is on.** Casting or parsing a malformed string (for example with **`cast`**, **`to_date`** or **`to_timestamp`**) raises an error instead of returning **`null`**. Use the **`try_*`** variants (**`try_cast`**, **`try_to_timestamp`**, ...) when the input can be malformed. See the <a href="https://docs.databricks.com/aws/en/compute/serverless/limitations" target="_blank">serverless compute limitations</a>.
# MAGIC > - **The default session time zone is `Etc/UTC`.** Functions such as **`date_format`**, **`hour`**, **`dayofweek`** or **`to_date`** on a timestamp use the session time zone, so the results can differ if you change **`spark.sql.session.timeZone`** (which is supported on serverless; see <a href="https://docs.databricks.com/aws/en/spark/conf" target="_blank">Spark configuration properties</a>).
# MAGIC >
# MAGIC > The **`events`** table is created from synthetic data; its event timestamps fall between 2020-06-19 and 2020-06-25.

# COMMAND ----------

# MAGIC %run ./Includes/Classroom-Setup-00.09

# COMMAND ----------

# MAGIC %md Let's use a subset of the BedBricks events dataset to practice working with date times.

# COMMAND ----------

from pyspark.sql.functions import col

df = spark.table("events").select("user_id", col("event_timestamp").alias("timestamp"))
display(df)

# COMMAND ----------

# MAGIC %md ### Built-In Functions: Date Time Functions
# MAGIC Here are a few built-in functions to manipulate dates and times in Spark.
# MAGIC
# MAGIC | Method | Description |
# MAGIC | --- | --- |
# MAGIC | **`add_months`** | Returns the date that is numMonths after startDate |
# MAGIC | **`current_timestamp`** | Returns the current timestamp at the start of query evaluation as a timestamp column |
# MAGIC | **`date_format`** | Converts a date/timestamp/string to a value of string in the format specified by the date format given by the second argument. |
# MAGIC | **`dayofweek`** | Extracts the day of the month as an integer from a given date/timestamp/string |
# MAGIC | **`from_unixtime`** | Converts the number of seconds from unix epoch (1970-01-01 00:00:00 UTC) to a string representing the timestamp of that moment in the current session time zone in the yyyy-MM-dd HH:mm:ss format |
# MAGIC | **`minute`** | Extracts the minutes as an integer from a given date/timestamp/string. |
# MAGIC | **`unix_timestamp`** | Converts time string with given pattern to Unix timestamp (in seconds) |

# COMMAND ----------

# MAGIC %md ### Cast to Timestamp
# MAGIC
# MAGIC #### **`cast()`**
# MAGIC Casts column to a different data type, specified using string representation or DataType.

# COMMAND ----------

timestamp_df = df.withColumn("timestamp", (col("timestamp") / 1e6).cast("timestamp"))
display(timestamp_df)

# COMMAND ----------

from pyspark.sql.types import TimestampType

timestamp_df = df.withColumn("timestamp", (col("timestamp") / 1e6).cast(TimestampType()))
display(timestamp_df)

# COMMAND ----------

# MAGIC %md #### Parse strings safely
# MAGIC
# MAGIC #### **`try_to_timestamp()`**
# MAGIC Parses a string to a timestamp with the given pattern. With ANSI mode enabled, **`to_timestamp`** fails the whole query on a malformed value, while **`try_to_timestamp`** returns **`null`** for it.

# COMMAND ----------

from pyspark.sql.functions import lit, try_to_timestamp

strings_df = spark.createDataFrame([("2020-06-18 12:30:00",), ("not a timestamp",)], "raw string")

display(strings_df.withColumn("timestamp", try_to_timestamp(col("raw"), lit("yyyy-MM-dd HH:mm:ss"))))

# COMMAND ----------

# MAGIC %md ### Datetimes
# MAGIC
# MAGIC There are several common scenarios for datetime usage in Spark:
# MAGIC
# MAGIC - CSV/JSON datasources use the pattern string for parsing and formatting datetime content.
# MAGIC - Datetime functions related to convert StringType to/from DateType or TimestampType e.g. **`unix_timestamp`**, **`date_format`**, **`from_unixtime`**, **`to_date`**, **`to_timestamp`**, etc.
# MAGIC
# MAGIC #### Datetime Patterns for Formatting and Parsing
# MAGIC Spark uses <a href="https://spark.apache.org/docs/latest/sql-ref-datetime-pattern.html" target="_blank">pattern letters for date and timestamp parsing and formatting</a>. A subset of these patterns are shown below.
# MAGIC
# MAGIC | Symbol | Meaning         | Presentation | Examples               |
# MAGIC | ------ | --------------- | ------------ | ---------------------- |
# MAGIC | G      | era             | text         | AD; Anno Domini        |
# MAGIC | y      | year            | year         | 2020; 20               |
# MAGIC | D      | day-of-year     | number(3)    | 189                    |
# MAGIC | M/L    | month-of-year   | month        | 7; 07; Jul; July       |
# MAGIC | d      | day-of-month    | number(3)    | 28                     |
# MAGIC | Q/q    | quarter-of-year | number/text  | 3; 03; Q3; 3rd quarter |
# MAGIC | E      | day-of-week     | text         | Tue; Tuesday           |
# MAGIC
# MAGIC <img src="https://files.training.databricks.com/images/icon_warn_32.png" alt="Warning"> Spark's handling of dates and timestamps changed in version 3.0, and the patterns used for parsing and formatting these values changed as well. For a discussion of these changes, please reference <a href="https://databricks.com/blog/2020/07/22/a-comprehensive-look-at-dates-and-timestamps-in-apache-spark-3-0.html" target="_blank">this Databricks blog post</a>. 

# COMMAND ----------

# MAGIC %md #### Format date
# MAGIC
# MAGIC #### **`date_format()`**
# MAGIC Converts a date/timestamp/string to a string formatted with the given date time pattern. The result is rendered in the session time zone (`Etc/UTC` by default on serverless compute).

# COMMAND ----------

from pyspark.sql.functions import date_format

formatted_df = (timestamp_df
                .withColumn("date string", date_format("timestamp", "MMMM dd, yyyy"))
                .withColumn("time string", date_format("timestamp", "HH:mm:ss.SSSSSS"))
               )
display(formatted_df)

# COMMAND ----------

# MAGIC %md #### Extract datetime attribute from timestamp
# MAGIC
# MAGIC #### **`year`**
# MAGIC Extracts the year as an integer from a given date/timestamp/string.
# MAGIC
# MAGIC ##### Similar methods: **`month`**, **`dayofweek`**, **`minute`**, **`second`**, etc.

# COMMAND ----------

from pyspark.sql.functions import year, month, dayofweek, minute, second

datetime_df = (timestamp_df
               .withColumn("year", year(col("timestamp")))
               .withColumn("month", month(col("timestamp")))
               .withColumn("dayofweek", dayofweek(col("timestamp")))
               .withColumn("minute", minute(col("timestamp")))
               .withColumn("second", second(col("timestamp")))
              )
display(datetime_df)

# COMMAND ----------

# MAGIC %md #### Convert to Date
# MAGIC
# MAGIC #### **`to_date`**
# MAGIC Converts the column into DateType by casting rules to DateType.

# COMMAND ----------

from pyspark.sql.functions import to_date

date_df = timestamp_df.withColumn("date", to_date(col("timestamp")))
display(date_df)

# COMMAND ----------

# MAGIC %md ### Manipulate Datetimes
# MAGIC #### **`date_add`**
# MAGIC Returns the date that is the given number of days after start. The start is converted to a date explicitly with **`to_date`**, because ANSI mode is strict about implicit conversions.

# COMMAND ----------

from pyspark.sql.functions import date_add

plus_2_df = timestamp_df.withColumn("plus_two_days", date_add(to_date(col("timestamp")), 2))
display(plus_2_df)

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