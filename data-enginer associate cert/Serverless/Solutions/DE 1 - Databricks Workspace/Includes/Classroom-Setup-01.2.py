# Databricks notebook source
# MAGIC %run ../../../Includes/_serverless_common

# COMMAND ----------

def _create_demo_tmp_vw():
    print("Creating the temp view demo_tmp_vw")

    spark.sql("""
        CREATE OR REPLACE TEMP VIEW demo_tmp_vw(name, value) AS VALUES
        ("Yi", 1),
        ("Ali", 2),
        ("Selina", 3)
        """)

# COMMAND ----------

DA.reset_lesson()
DA.init(datasets=["ecommerce"])

_create_demo_tmp_vw()

DA.conclude_setup()
