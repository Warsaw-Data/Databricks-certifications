# Databricks notebook source
# MAGIC %run ../../../Includes/_serverless_common

# COMMAND ----------

def _create_silver():
    # Free Edition: schemas in the `workspace` catalog replace the per-user catalog of the original course
    spark.sql(f"USE CATALOG {DA.catalog_name}")

    spark.sql("CREATE SCHEMA IF NOT EXISTS dea_uc_silver")

    spark.sql("""
    CREATE OR REPLACE TABLE dea_uc_silver.heartrate_device (
    device_id  INT,
    mrn        STRING,
    name       STRING,
    time       TIMESTAMP,
    heartrate  DOUBLE
    )""")

    spark.sql("""
    INSERT INTO dea_uc_silver.heartrate_device VALUES
    (23,'40580129','Nicholas Spears',TIMESTAMP '2020-02-01 00:01:58',54.0122153343),
    (17,'52804177','Lynn Russell',TIMESTAMP '2020-02-01 00:02:55',92.5136468131),
    (37,'65300842','Samuel Hughes',TIMESTAMP '2020-02-01 00:08:58',52.1354807863),
    (23,'40580129','Nicholas Spears',TIMESTAMP '2020-02-01 00:16:51',54.6477014191),
    (17,'52804177','Lynn Russell',TIMESTAMP '2020-02-01 00:18:08',95.033344842),
    (37,'65300842','Samuel Hughes',TIMESTAMP '2020-02-01 00:23:58',57.3391541312),
    (23,'40580129','Nicholas Spears',TIMESTAMP '2020-02-01 00:31:58',56.6165053697),
    (17,'52804177','Lynn Russell',TIMESTAMP '2020-02-01 00:32:56',94.8134313932),
    (37,'65300842','Samuel Hughes',TIMESTAMP '2020-02-01 00:38:54',56.2469995332),
    (23,'40580129','Nicholas Spears',TIMESTAMP '2020-02-01 00:46:57',54.8372685558)""")

# COMMAND ----------

def _create_gold():
    spark.sql(f"USE CATALOG {DA.catalog_name}")
    spark.sql("CREATE SCHEMA IF NOT EXISTS dea_uc_gold")

# COMMAND ----------

DA.reset_lesson()
DA.init()

DA.lesson_schemas = ["dea_uc_silver", "dea_uc_gold"]
for schema in DA.lesson_schemas:
    spark.sql(f"DROP SCHEMA IF EXISTS {DA.catalog_name}.{schema} CASCADE")

_create_silver()
_create_gold()

def try_sql(statement, show=False):
    """Runs a statement that may not be permitted in a single-user workspace; prints the reason instead of failing."""
    try:
        result = spark.sql(statement)
        if show:
            display(result)
        print(f"OK: {statement}")
    except Exception as e:
        print(f"SKIPPED (not permitted here): {statement}\n  {str(e).strip().splitlines()[0]}")

DA.try_sql = try_sql

DA.conclude_setup()
