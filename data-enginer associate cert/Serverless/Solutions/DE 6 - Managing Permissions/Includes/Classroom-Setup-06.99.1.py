# Databricks notebook source
# MAGIC %run ../../../Includes/_serverless_common

# COMMAND ----------

DA.reset_lesson()
DA.init()

# hive_metastore is not available in Databricks Free Edition: the "legacy" source table is simulated by a Unity Catalog table.
# Like the CSV-based original, all columns are strings (including the literal 'NA' markers).
DA.my_schema_name = "dea_uc_legacy"
spark.sql(f"DROP SCHEMA IF EXISTS {DA.catalog_name}.{DA.my_schema_name} CASCADE")
spark.sql(f"CREATE SCHEMA {DA.catalog_name}.{DA.my_schema_name}")

spark.sql(f"""
CREATE OR REPLACE TABLE {DA.catalog_name}.{DA.my_schema_name}.movies AS
SELECT * FROM VALUES
  ('1', '$',                    '1971', '121', 'NA',       '6.4', '348'),
  ('2', '$1000 a Touchdown',    '1939', '71',  'NA',       '6.0', '20'),
  ('3', '$windle',              '2002', '93',  'NA',       '5.3', '200'),
  ('4', 'Sample Film One',      '1999', '102', '5000000',  '7.1', '1520'),
  ('5', 'Sample Film Two',      '2008', '115', '120000000','7.8', '40211'),
  ('6', 'Sample Film Three',    'NA',   '88',  '350000',   '6.9', '87'),
  ('7', 'Sample Film Four',     '2015', '131', '45000000', 'NA',  '9')
AS t(_c0, title, year, length, budget, rating, votes)
""")

# Show predefined tables
print(f"Predefined tables in \"{DA.catalog_name}.{DA.my_schema_name}\":")
tables = spark.sql(f"SHOW TABLES IN {DA.catalog_name}.{DA.my_schema_name}").filter("isTemporary == false").select("tableName").collect()
if len(tables) == 0: print("  -none-")
for row in tables: print(f"  {row[0]}")

DA.conclude_setup()
