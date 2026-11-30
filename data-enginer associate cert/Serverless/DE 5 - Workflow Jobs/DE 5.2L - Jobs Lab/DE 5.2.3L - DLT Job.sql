-- Databricks notebook source
-- MAGIC %md
-- MAGIC > **Serverless version:** this notebook is the source code of a pipeline (Lakeflow Spark Declarative Pipelines, formerly Delta Live Tables). It runs in the pipeline, not interactively. The pipeline settings `source` (the landing directory in a Volume) and `datasets_path` (the datasets root) are set in the pipeline configuration. `input_file_name()` is not supported on Unity Catalog compute, so the source file is read from `_metadata.file_path`. `from_unixtime` receives a `BIGINT` explicitly, because ANSI mode does not implicitly cast `DOUBLE` to `BIGINT`, and the daily averages are a materialized view (they are recomputed from `recordings_enriched`) because an aggregate that changes with every new file does not fit an append-only streaming table.

-- COMMAND ----------

CREATE OR REFRESH STREAMING TABLE recordings_bronze
AS SELECT current_timestamp() receipt_time, _metadata.file_path source_file, *
  FROM cloud_files("${source}", "json", map("cloudFiles.schemaHints", "time DOUBLE"))

-- COMMAND ----------

CREATE OR REFRESH STREAMING TABLE pii
AS SELECT *
  FROM cloud_files("${datasets_path}/healthcare/patient", "csv", map("header", "true", "cloudFiles.inferColumnTypes", "true"))

-- COMMAND ----------

CREATE OR REFRESH STREAMING TABLE recordings_enriched
  (CONSTRAINT positive_heartrate EXPECT (heartrate > 0) ON VIOLATION DROP ROW)
AS SELECT 
  CAST(a.device_id AS INTEGER) device_id, 
  CAST(a.mrn AS LONG) mrn, 
  CAST(a.heartrate AS DOUBLE) heartrate, 
  CAST(from_unixtime(CAST(a.time AS BIGINT), 'yyyy-MM-dd HH:mm:ss') AS TIMESTAMP) time,
  b.name
  FROM STREAM(live.recordings_bronze) a
  INNER JOIN STREAM(live.pii) b
  ON a.mrn = b.mrn

-- COMMAND ----------

CREATE OR REFRESH MATERIALIZED VIEW daily_patient_avg
  COMMENT "Daily mean heartrates by patient"
AS SELECT mrn, name, MEAN(heartrate) avg_heartrate, DATE(time) `date`
  FROM live.recordings_enriched
  GROUP BY mrn, name, DATE(time)
