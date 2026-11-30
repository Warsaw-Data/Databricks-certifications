# Databricks notebook source
# MAGIC %md
# MAGIC # 00 - Environment Check (serverless / Databricks Free Edition)
# MAGIC
# MAGIC Run this notebook first, attached to **Serverless** compute. It checks the things every lesson in this folder relies on:
# MAGIC
# MAGIC 1. the notebook runs on serverless compute
# MAGIC 2. catalog `workspace` exists and you can create a schema and a Volume in it
# MAGIC 3. files can be written to and read from a Volume (`/Volumes/...`)
# MAGIC 4. managed Delta tables can be created and dropped
# MAGIC 5. the synthetic course datasets can be generated
# MAGIC
# MAGIC It creates only `workspace.dea_course` and `workspace.dea_datasets`. Nothing is downloaded from the internet.
# MAGIC
# MAGIC If a check fails, copy the error text (without personal information) and use it to troubleshoot or report the problem.

# COMMAND ----------

# MAGIC %run ./Includes/_serverless_common

# COMMAND ----------

import os

results = []

def check(name, fn):
    try:
        detail = fn()
        results.append((name, "PASS", detail or ""))
    except Exception as e:
        results.append((name, "FAIL", f"{type(e).__name__}: {str(e)[:300]}"))

# COMMAND ----------

check("Serverless compute", lambda: os.environ.get("DATABRICKS_RUNTIME_VERSION", "unknown"))

def _check_serverless():
    assert os.environ.get("DATABRICKS_RUNTIME_VERSION", "").startswith("client."), "not serverless compute"
check("Attached to serverless", _check_serverless)

check("Catalog 'workspace' exists", lambda: DA._check_environment())

def _schemas():
    DA._create_schemas()
    return f"{DA.catalog_name}.{DA.schema_name}, {DA.catalog_name}.{DA.datasets_schema_name}"
check("Create schemas and Volumes", _schemas)

def _volume_io():
    path = f"{DA.paths.working_dir}/_env_check.txt"
    dbutils.fs.put(path, "hello", True)
    assert dbutils.fs.head(path) == "hello"
    with open(path) as f:
        assert f.read() == "hello"
    dbutils.fs.rm(path)
check("Write/read a file in a Volume", _volume_io)

def _delta():
    spark.sql(f"CREATE OR REPLACE TABLE {DA.catalog_name}.{DA.schema_name}._env_check AS SELECT 1 AS id")
    assert spark.table(f"{DA.catalog_name}.{DA.schema_name}._env_check").count() == 1
    spark.sql(f"DROP TABLE {DA.catalog_name}.{DA.schema_name}._env_check")
check("Create/drop a managed Delta table", _delta)

def _ansi():
    return f"ansi={spark.conf.get('spark.sql.ansi.enabled')}"
check("ANSI mode setting readable", _ansi)

def _datasets():
    DA.require_datasets("ecommerce")
    assert len(dbutils.fs.ls(f"{DA.paths.datasets}/ecommerce")) > 0
    return f"{DA.paths.datasets}/ecommerce"
check("Generate the 'ecommerce' dataset", _datasets)

# COMMAND ----------

import pandas as pd
report = pd.DataFrame(results, columns=["check", "result", "detail"])
display(report)
failed = [r for r in results if r[1] == "FAIL"]
assert not failed, f"{len(failed)} check(s) failed; see the table above."
print("All checks passed. Continue with DE 0.")
