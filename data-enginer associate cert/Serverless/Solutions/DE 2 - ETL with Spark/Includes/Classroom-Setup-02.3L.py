# Databricks notebook source
# MAGIC %run ../../../Includes/_serverless_common

# COMMAND ----------

DA.reset_lesson()
DA.init(datasets=["ecommerce"])

DA.paths.kafka_events = f"{DA.paths.datasets}/ecommerce/raw/events-kafka"

DA.conclude_setup()
