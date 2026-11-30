# Databricks notebook source
# MAGIC %run ../../../Includes/_serverless_common

# COMMAND ----------

# lesson: Writing delta 
def _create_eltwss_users_update():
    import time
    import pyspark.sql.functions as F
    start = int(time.time())
    print(f"\nCreating the table \"users_dirty\"", end="...")

    df = spark.createDataFrame(data=[(None, None, None, None), (None, None, None, None), (None, None, None, None)], 
                               schema="user_id: string, user_first_touch_timestamp: long, email:string, updated:timestamp")
    (spark.read
          .parquet(f"{DA.paths.datasets}/ecommerce/raw/users-30m")
          .withColumn("updated", F.current_timestamp())
          .union(df)
          .write
          .mode("overwrite")
          .saveAsTable("users_dirty"))
    
    total = spark.read.table("users_dirty").count()
    print(f"({int(time.time())-start} seconds / {total:,} records)")

# COMMAND ----------

DA.reset_lesson()
DA.init(datasets=["ecommerce"])

_create_eltwss_users_update()
    
DA.conclude_setup()
