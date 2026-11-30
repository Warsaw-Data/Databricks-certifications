# Databricks notebook source
# MAGIC %run ../../../Includes/_serverless_common

# COMMAND ----------

DA.reset_lesson()
DA.init(datasets=["ecommerce"])

DA.paths.kafka_events = f"{DA.paths.datasets}/ecommerce/raw/events-kafka"

# A temporary view replaces the original external table: Unity Catalog tables cannot be created on top of Volume paths
spark.sql(f"""
CREATE OR REPLACE TEMPORARY VIEW events_json
  (key BINARY, offset BIGINT, partition INT, timestamp BIGINT, topic STRING, value BINARY)
USING JSON 
OPTIONS (path = "{DA.paths.kafka_events}")
""")

DA.conclude_setup()
