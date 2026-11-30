-- Databricks notebook source
-- MAGIC %md-sandbox
-- MAGIC
-- MAGIC <div style="text-align: center; line-height: 0; padding-top: 9px;">
-- MAGIC   <img src="https://databricks.com/wp-content/uploads/2018/03/db-academy-rgb-1200px.png" alt="Databricks Learning" style="width: 600px">
-- MAGIC </div>

-- COMMAND ----------

-- MAGIC %md
-- MAGIC # Upgrade a table to Unity Catalog
-- MAGIC
-- MAGIC In this notebook you will learn how to:
-- MAGIC * Migrate a table from the existing legacy Hive metastore to Unity Catalog
-- MAGIC * Create appropriate grants to enable others to access the table
-- MAGIC * Perform simple transformations on a table while migrating to Unity Catalog

-- COMMAND ----------

-- MAGIC %md
-- MAGIC > **⚠️ This section may be outdated.** The legacy Hive metastore (`hive_metastore`) is not available on serverless compute in Databricks Free Edition, so a real upgrade from it cannot be performed there; upgrading Hive tables to Unity Catalog is also now covered by dedicated tools and documentation. See the current documentation: [Unity Catalog](https://docs.databricks.com/aws/en/data-governance/unity-catalog/).
-- MAGIC
-- MAGIC > **Serverless version:** the legacy Hive table is **simulated** by a Unity Catalog table named `workspace.dea_uc_legacy.movies` with a few sample rows (all columns are strings, like a table loaded from a CSV file without schema inference). The upgrade itself, a **CREATE TABLE AS SELECT** into a new schema, runs exactly as described. Statements that touch `hive_metastore`, and grants for the *analysts* group, are commented out.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Set Up
-- MAGIC
-- MAGIC Run the following cells to perform some setup. This will create a schema called **dea_uc_legacy** in the `workspace` catalog containing an example source table called **movies**, which stands in for a table in the legacy Hive metastore.

-- COMMAND ----------

-- MAGIC %run ../Includes/Classroom-Setup-06.99.1

-- COMMAND ----------

-- MAGIC %md
-- MAGIC In the original lesson, we would now have a table called **movies** in a user-specific database of the legacy Hive metastore (`hive_metastore.<your_schema>.movies`). Here the same table lives in the **dea_uc_legacy** schema. Let's preview the data stored in this table.

-- COMMAND ----------

SELECT * FROM workspace.dea_uc_legacy.movies LIMIT 10

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Set up destination
-- MAGIC
-- MAGIC With a source table in place, let's set up a destination in Unity Catalog to migrate our table to.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Select Unity Catalog metastore for usage
-- MAGIC
-- MAGIC In the original lesson a catalog with a user-specific name was created for you. In Databricks Free Edition we use the default catalog, **`workspace`**. Let's begin by selecting this catalog. This eliminates the need to have to specify a catalog in your table references.

-- COMMAND ----------

USE CATALOG workspace

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Create and select schema for usage
-- MAGIC
-- MAGIC Since the `workspace` catalog is shared with other work in your workspace, we use a distinctive schema name to avoid interfering with other objects.
-- MAGIC
-- MAGIC Let's create a schema called **dea_uc_bronze_datasets**.

-- COMMAND ----------

CREATE SCHEMA IF NOT EXISTS dea_uc_bronze_datasets

-- COMMAND ----------

-- MAGIC %md
-- MAGIC Now let's select the newly created schema to further simplify working with the destination table. Again, this step is not necessary but it will further simplify references to your upgraded tables.

-- COMMAND ----------

USE dea_uc_bronze_datasets

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Upgrade the table
-- MAGIC
-- MAGIC Copying the table boils down to a simple **CREATE TABLE AS SELECT** (CTAS) operation, using the three-level namespace to specify the source table. We do not need to specify the destination using three levels due to the **USE CATALOG** and **USE** statements run previously.
-- MAGIC
-- MAGIC Note: for large tables this operation can take time as all table data is copied.

-- COMMAND ----------

CREATE OR REPLACE TABLE movies
AS SELECT * FROM workspace.dea_uc_legacy.movies

-- COMMAND ----------

-- MAGIC %md
-- MAGIC The table is now copied, with the new table under Unity Catalog control. Let's quickly check to see any grants on the new table.

-- COMMAND ----------

SHOW GRANTS ON movies

-- COMMAND ----------

-- MAGIC %md
-- MAGIC Currently there are no grants.
-- MAGIC
-- MAGIC In the original lesson we would now examine the grants on the original table in the legacy Hive metastore using the statement shown in the next cell. It is commented out, because `hive_metastore` is not available in Databricks Free Edition.

-- COMMAND ----------

-- SHOW GRANTS ON hive_metastore.<your_schema>.movies

-- COMMAND ----------

-- MAGIC %md
-- MAGIC In the original lesson this gave an error since this table lives in the legacy metastore and the cluster did not have legacy table access control enabled. This highlights a key benefit of Unity Catalog: no additional configuration is needed to acheive a secure solution. Unity Catalog is secure by default.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Grant access to table [optional]
-- MAGIC
-- MAGIC With a new table in place, let's allow users in the **analysts** group to read from it.
-- MAGIC
-- MAGIC In the original lesson you could only perform this section if you followed along with the *Manage users and groups* exercise and created a Unity Catalog group named **analysts**, and you were prompted to run some queries as a secondary user:
-- MAGIC
-- MAGIC 1. Open a separate private browsing session and log in to Databricks SQL using the user id you created when performing *Manage users and groups*.
-- MAGIC 1. Create a SQL endpoint following the instructions in *Create SQL Endpoint in Unity Catalog*.
-- MAGIC 1. Prepare to enter queries as instructed below in that environment.
-- MAGIC
-- MAGIC **This is not possible in Databricks Free Edition** (single user, no account console), so the statements below are commented out. In a workspace where you have such a group and user, uncomment them and run them in sequence.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Grant SELECT privilege on table
-- MAGIC
-- MAGIC The first requirement is to grant the **SELECT** privilege on the new table to the **analysts** group.

-- COMMAND ----------

-- GRANT SELECT ON TABLE movies to `analysts`

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Grant USAGE privilege on schema
-- MAGIC
-- MAGIC **USAGE** privilege is also required on the schema (and on the catalog).

-- COMMAND ----------

-- GRANT USAGE ON SCHEMA `dea_uc_bronze_datasets` TO `analysts`

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Access table as user
-- MAGIC
-- MAGIC With appropriate grants in place, the secondary user would attempt to read from the table in their Databricks SQL environment. 
-- MAGIC
-- MAGIC Run the following cell to output a query statement that reads from the newly created table. In the original lesson, you copy the output into a new query within the SQL environment of your secondary user, and run the query.

-- COMMAND ----------

-- MAGIC %python
-- MAGIC print(f"SELECT * FROM {DA.catalog_name}.dea_uc_bronze_datasets.movies")

-- COMMAND ----------

-- MAGIC %md
-- MAGIC
-- MAGIC ## Transform table while upgrading
-- MAGIC
-- MAGIC Migrating a table to Unity Catalog is itself a simple operation, but the overall move to Unity Catalog is a big one for any organization. It's a great time to closely consider your tables and schemas and whether they still address your organization's business requirements that may have changed over time.
-- MAGIC
-- MAGIC The example we saw earlier takes an exact copy of the source table. Since migrating a table is a simple **CREATE TABLE AS SELECT** operation, we can perform any transformations during the migration that can be performed with **SELECT**. For example, let's expand on the previous example to do the following tranformations:
-- MAGIC * Assign the name *idx* to the first column
-- MAGIC * Additionally select only the columns **title**, **year**, **budget** and **rating**
-- MAGIC * Convert **year** and **budget** to **INT** (replacing any value that is not a number, such as the string *NA*, with 0 for **budget**)
-- MAGIC * Convert **rating** to **DOUBLE**
-- MAGIC
-- MAGIC Note: with ANSI mode enabled (the default on serverless compute), **`CAST`** raises an error for a value such as *NA*. We therefore use **`try_cast`**, which returns **NULL** instead. As a result, **year** and **rating** are **NULL** where the source holds *NA*.

-- COMMAND ----------

CREATE OR REPLACE TABLE movies
AS SELECT
  _c0 AS idx,
  title,
  try_cast(year AS INT) AS year,
  COALESCE(try_cast(budget AS INT), 0) AS budget,
  try_cast(rating AS DOUBLE) AS rating
FROM workspace.dea_uc_legacy.movies

-- COMMAND ----------

SELECT * FROM movies

-- COMMAND ----------

-- MAGIC %md
-- MAGIC If you are running queries as a secondary user, re-run the previous query in the Databricks SQL environment of the secondary user. Verify that:
-- MAGIC 1. the table can still be accessed
-- MAGIC 1. the table schema has been updated

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Clean up
-- MAGIC Run the following cells to remove the source and destination schemas and tables that were used in this example.

-- COMMAND ----------

DROP SCHEMA IF EXISTS workspace.dea_uc_bronze_datasets CASCADE;
DROP SCHEMA IF EXISTS workspace.dea_uc_legacy CASCADE;

-- COMMAND ----------

-- MAGIC %python
-- MAGIC DA.cleanup()

-- COMMAND ----------

-- MAGIC %md-sandbox
-- MAGIC &copy; 2023 Databricks, Inc. All rights reserved.<br/>
-- MAGIC Apache, Apache Spark, Spark and the Spark logo are trademarks of the <a href="https://www.apache.org/">Apache Software Foundation</a>.<br/>
-- MAGIC <br/>
-- MAGIC <a href="https://databricks.com/privacy-policy">Privacy Policy</a> | <a href="https://databricks.com/terms-of-use">Terms of Use</a> | <a href="https://help.databricks.com/">Support</a>
