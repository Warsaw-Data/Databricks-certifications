-- Databricks notebook source
-- MAGIC %md-sandbox
-- MAGIC
-- MAGIC <div style="text-align: center; line-height: 0; padding-top: 9px;">
-- MAGIC   <img src="https://databricks.com/wp-content/uploads/2018/03/db-academy-rgb-1200px.png" alt="Databricks Learning" style="width: 600px">
-- MAGIC </div>

-- COMMAND ----------

-- MAGIC %md
-- MAGIC # Create and share tables in Unity Catalog
-- MAGIC
-- MAGIC In this notebook you will learn how to:
-- MAGIC * Create schemas and tables
-- MAGIC * Control access to schemas and tables
-- MAGIC * Explore grants on various objects in Unity Catalog

-- COMMAND ----------

-- MAGIC %md
-- MAGIC > **Serverless version:** Databricks Free Edition is a single-user workspace, so this notebook creates its schemas in the `workspace` catalog (with the prefix `dea_uc_`) instead of in a per-user catalog. Grants for the *analysts* group and the queries of a second user are kept as commented-out examples; to still see grants in action, an optional guarded cell grants access to the built-in `account users` group and reports a message instead of failing if that is not permitted.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Set Up
-- MAGIC
-- MAGIC Run the following cells to perform some setup. 
-- MAGIC
-- MAGIC The catalog used in this lesson is **`workspace`**, the default catalog of Databricks Free Edition. In the original course a unique catalog was generated for every student to avoid conflicts in a shared training environment. Here, all schemas created by this lesson are prefixed with `dea_uc_` and removed again at the end.
-- MAGIC
-- MAGIC In your own environment you are free to choose your own catalog names, but be careful about affecting other users & systems in that environment.

-- COMMAND ----------

-- MAGIC %run ./Includes/Classroom-Setup-06.2

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Unity Catalog three-level namespace
-- MAGIC
-- MAGIC Most SQL developers will be familiar with using a two-level namespace to unambiguously address tables within a schema as follows:
-- MAGIC
-- MAGIC     SELECT * FROM schema.table;
-- MAGIC
-- MAGIC Unity Catalog introduces the concept of a *catalog* that resides above the schema in the object hierarchy. Metastores can host any number of catalogs, which in turn can host any number of schemas. To deal with this additional level, complete table references in Unity Catalog use a three-level namespace. The following statement exemplifies this:
-- MAGIC
-- MAGIC     SELECT * FROM catalog.schema.table;
-- MAGIC     
-- MAGIC SQL developers will probably also be familiar with the **`USE`** statement to select a default schema, to avoid having to always specify a schema when referencing tables. Unity Catalog augments this with the **`USE CATALOG`** statement, which similarly selects a default catalog.
-- MAGIC
-- MAGIC To simplify your experience, the setup selected the `workspace` catalog as the default, as you can see in the following command.

-- COMMAND ----------

SELECT current_catalog(), current_database()

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Create and use a new schema
-- MAGIC
-- MAGIC Let's create a new schema exclusively for our use in this exercise, then set this as the default so we can reference tables by name only.

-- COMMAND ----------

CREATE SCHEMA IF NOT EXISTS dea_uc_my_own_schema;
USE dea_uc_my_own_schema;

SELECT current_database()

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Create Delta architecture
-- MAGIC
-- MAGIC Let's create and populate a simple collection of schemas and tables persuant to the Delta architecture:
-- MAGIC * A silver schema containing patient heart rate data as read from a medical device
-- MAGIC * A gold schema table that averages heart rate data per patient on a daily basis
-- MAGIC
-- MAGIC For now, there will be no bronze table in this simple example.
-- MAGIC
-- MAGIC Note that the silver and gold schemas are named **`dea_uc_patient_silver`** and **`dea_uc_patient_gold`**. We need only specify the schema and table name below, since we have set a default catalog above.

-- COMMAND ----------

CREATE SCHEMA IF NOT EXISTS dea_uc_patient_silver;

CREATE OR REPLACE TABLE dea_uc_patient_silver.heartrate (
  device_id  INT,
  mrn        STRING,
  name       STRING,
  time       TIMESTAMP,
  heartrate  DOUBLE
);

INSERT INTO dea_uc_patient_silver.heartrate VALUES
  (23,'40580129','Nicholas Spears',TIMESTAMP '2020-02-01 00:01:58',54.0122153343),
  (17,'52804177','Lynn Russell',TIMESTAMP '2020-02-01 00:02:55',92.5136468131),
  (37,'65300842','Samuel Hughes',TIMESTAMP '2020-02-01 00:08:58',52.1354807863),
  (23,'40580129','Nicholas Spears',TIMESTAMP '2020-02-01 00:16:51',54.6477014191),
  (17,'52804177','Lynn Russell',TIMESTAMP '2020-02-01 00:18:08',95.033344842),
  (37,'65300842','Samuel Hughes',TIMESTAMP '2020-02-01 00:23:58',57.3391541312),
  (23,'40580129','Nicholas Spears',TIMESTAMP '2020-02-01 00:31:58',56.6165053697),
  (17,'52804177','Lynn Russell',TIMESTAMP '2020-02-01 00:32:56',94.8134313932),
  (37,'65300842','Samuel Hughes',TIMESTAMP '2020-02-01 00:38:54',56.2469995332),
  (23,'40580129','Nicholas Spears',TIMESTAMP '2020-02-01 00:46:57',54.8372685558)

-- COMMAND ----------

CREATE SCHEMA IF NOT EXISTS dea_uc_patient_gold;

CREATE OR REPLACE TABLE dea_uc_patient_gold.heartrate_stats AS (
  SELECT mrn, name, MEAN(heartrate) avg_heartrate, DATE_TRUNC("DD", time) date
  FROM dea_uc_patient_silver.heartrate
  GROUP BY mrn, name, DATE_TRUNC("DD", time)
);
  
SELECT * FROM dea_uc_patient_gold.heartrate_stats;  

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Grant access to gold schema [optional]
-- MAGIC
-- MAGIC Now let's allow users in the **analysts** group to read from the **gold** schema.
-- MAGIC
-- MAGIC In the original lesson you could only perform this section if you followed along with the *Manage users and groups* exercise and created a Unity Catalog group named **analysts**, and a second user who runs queries in a separate private browsing session in Databricks SQL (using a SQL warehouse). **This is not possible in Databricks Free Edition**, which has a single user and no account console. The `GRANT` statements for *analysts* below are therefore commented out; in a workspace where you have such a group, uncomment them and run them in sequence.
-- MAGIC
-- MAGIC To nevertheless see grants in action, the guarded cells in this section issue the same kind of grants to the built-in **`account users`** group. They print a message instead of failing if your workspace does not allow them.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC Let's grant **SELECT** privilege on the **gold** table.

-- COMMAND ----------

-- GRANT SELECT ON TABLE dea_uc_patient_gold.heartrate_stats to `analysts`

-- COMMAND ----------

-- MAGIC %python
-- MAGIC try_sql("GRANT SELECT ON TABLE workspace.dea_uc_patient_gold.heartrate_stats TO `account users`")

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Query table as user
-- MAGIC
-- MAGIC With a **SELECT** grant in place, the secondary user would attempt to query the table in their own Databricks SQL environment.
-- MAGIC
-- MAGIC Run the following cell to output a query statement that reads from the **gold** table. In the original lesson, you copy the output into a new query within the SQL environment of your secondary user, and run the query.

-- COMMAND ----------

-- MAGIC %python
-- MAGIC print(f"SELECT * FROM {DA.catalog_name}.dea_uc_patient_gold.heartrate_stats")

-- COMMAND ----------

-- MAGIC %md
-- MAGIC This would not work yet, because **SELECT** privilege on the table alone is insufficient. **USAGE** privilege is also required on the containing elements. Let's correct this now by executing the following. The grant on the catalog is only shown as a comment, since the `workspace` catalog is shared with everything else in your workspace; the grant on the schema is issued to `account users` in the guarded cell.

-- COMMAND ----------

-- GRANT USAGE ON CATALOG workspace TO analysts;
-- GRANT USAGE ON SCHEMA dea_uc_patient_gold TO analysts

-- COMMAND ----------

-- MAGIC %python
-- MAGIC try_sql("GRANT USAGE ON SCHEMA workspace.dea_uc_patient_gold TO `account users`")

-- COMMAND ----------

-- MAGIC %md
-- MAGIC
-- MAGIC Repeating the query in the Databricks SQL environment of the secondary user, with these two grants in place the operation would succeed.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC
-- MAGIC ## Explore grants
-- MAGIC
-- MAGIC Let's explore the grants on some of the objects in the Unity Catalog hierarchy, starting with the **gold** table. As the owner of these objects, you are allowed to see their grants. If the `account users` grants above were skipped, the results below are simply empty.

-- COMMAND ----------

SHOW GRANTS ON TABLE workspace.dea_uc_patient_gold.heartrate_stats

-- COMMAND ----------

-- MAGIC %md
-- MAGIC In the original lesson there is only the **SELECT** grant we set up earlier. Now let's check the grants on **silver**.

-- COMMAND ----------

SHOW TABLES IN workspace.dea_uc_patient_silver;

-- COMMAND ----------

SHOW GRANTS ON TABLE workspace.dea_uc_patient_silver.heartrate

-- COMMAND ----------

-- MAGIC %md
-- MAGIC There are currently no grants on this table; only the owner can access this table.
-- MAGIC
-- MAGIC Now let's look at the containing schema.

-- COMMAND ----------

SHOW GRANTS ON SCHEMA workspace.dea_uc_patient_silver

-- COMMAND ----------

-- MAGIC %md
-- MAGIC There are currently no grants on this schema. 
-- MAGIC
-- MAGIC Now let's examine the **gold** schema, where we granted **USAGE** earlier.

-- COMMAND ----------

SHOW GRANTS ON SCHEMA workspace.dea_uc_patient_gold

-- COMMAND ----------

-- MAGIC %md
-- MAGIC Now let's examine the catalog. Viewing the grants of the shared `workspace` catalog requires privileges that you may not have, so the statement is run in a guarded cell.

-- COMMAND ----------

-- MAGIC %python
-- MAGIC try_sql("SHOW GRANTS ON CATALOG workspace", show=True)

-- COMMAND ----------

-- MAGIC %md
-- MAGIC In the original lesson we would see the **USAGE** grant we set up earlier. Here we did not grant anything on the catalog.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Clean up
-- MAGIC Run the following cells to remove the schemas that we created in this example. The **`CASCADE`** qualifier removes each schema together with its tables and the grants on them.

-- COMMAND ----------

DROP SCHEMA IF EXISTS workspace.dea_uc_my_own_schema CASCADE;
DROP SCHEMA IF EXISTS workspace.dea_uc_patient_silver CASCADE;
DROP SCHEMA IF EXISTS workspace.dea_uc_patient_gold CASCADE;

-- COMMAND ----------

-- MAGIC %python
-- MAGIC DA.cleanup()

-- COMMAND ----------

-- MAGIC %md-sandbox
-- MAGIC &copy; 2023 Databricks, Inc. All rights reserved.<br/>
-- MAGIC Apache, Apache Spark, Spark and the Spark logo are trademarks of the <a href="https://www.apache.org/">Apache Software Foundation</a>.<br/>
-- MAGIC <br/>
-- MAGIC <a href="https://databricks.com/privacy-policy">Privacy Policy</a> | <a href="https://databricks.com/terms-of-use">Terms of Use</a> | <a href="https://help.databricks.com/">Support</a>
