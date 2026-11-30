# Databricks notebook source
# MAGIC %run ../../../Includes/_serverless_common

# COMMAND ----------

DA.reset_lesson()
DA.init()

# Free Edition: schemas in the `workspace` catalog replace the per-user catalog of the original course
DA.my_new_catalog = DA.catalog_name
DA.lesson_schemas = ["dea_uc_my_own_schema", "dea_uc_patient_silver", "dea_uc_patient_gold"]
for schema in DA.lesson_schemas:
    spark.sql(f"DROP SCHEMA IF EXISTS {DA.my_new_catalog}.{schema} CASCADE")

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

# COMMAND ----------

current_catalog = spark.sql("SELECT current_catalog() as catalog").first()[0]

print(f"Current Catalog: {current_catalog}")
print(f"Your Catalog:    {DA.my_new_catalog}")
