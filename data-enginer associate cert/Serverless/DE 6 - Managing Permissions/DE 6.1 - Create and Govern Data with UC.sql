-- Databricks notebook source
-- MAGIC %md-sandbox
-- MAGIC
-- MAGIC <div style="text-align: center; line-height: 0; padding-top: 9px;">
-- MAGIC   <img src="https://databricks.com/wp-content/uploads/2018/03/db-academy-rgb-1200px.png" alt="Databricks Learning" style="width: 600px">
-- MAGIC </div>

-- COMMAND ----------

-- MAGIC %md
-- MAGIC # Create and govern data objects with Unity Catalog
-- MAGIC
-- MAGIC In this notebook you will learn how to:
-- MAGIC * Create catalogs, schemas, tables, views and user-defined functions
-- MAGIC * Control access to these objects
-- MAGIC * Use dynamic views to protect columns and rows within tables
-- MAGIC * Explore grants on various objects in Unity Catalog

-- COMMAND ----------

-- MAGIC %md
-- MAGIC > **Serverless version:** Databricks Free Edition is a single-user workspace without an account console, so this notebook uses the `workspace` catalog and a schema named `dea_uc_demo` instead of a per-user catalog. Anything that needs a second user, an *analysts* group, or the privilege to create a catalog is kept as a commented-out example with an explanation. Grants that can be tested safely are issued to the built-in `account users` group inside a guarded cell that reports a message instead of failing. The user-defined function is named `mask_text` instead of `mask`, because Databricks has a built-in `mask` function that takes precedence over a function with the same name.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Prerequisites
-- MAGIC
-- MAGIC To perform the **complete** original exercise (all steps, including those shown as comments), you would:
-- MAGIC * Have metastore admin permissions in order to create and manage a catalog
-- MAGIC * Have an *analysts* group containing another user with Databricks SQL access
-- MAGIC   * See notebook: Managing principals in Unity Catalog)
-- MAGIC * Have a SQL warehouse to which the user mentioned above has access
-- MAGIC   * See notebook: Creating compute resources for Unity Catalog access
-- MAGIC
-- MAGIC None of this is available in Databricks Free Edition, so you will follow along with a single user. The data object hierarchy, ownership, views, dynamic views, and the `SHOW GRANTS` statements all work with a single user.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Setup
-- MAGIC
-- MAGIC Run the following cell to perform some setup. It resets the lesson objects and prints the catalog and schema used in this lesson.

-- COMMAND ----------

-- MAGIC %run ./Includes/Classroom-Setup-06.1

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Unity Catalog's three-level namespace
-- MAGIC
-- MAGIC Anyone with SQL experience will likely be familiar with the traditional two-level namespace to address tables or views within a schema as follows, as shown in the following example query:
-- MAGIC
-- MAGIC     SELECT * FROM myschema.mytable;
-- MAGIC
-- MAGIC Unity Catalog introduces the concept of a **catalog** into the hierarchy. As a container for schemas, the catalog provides a new way for organizations to segregate their data. There can be as many catalogs as you like, which in turn can contain as many schemas as you like (the concept of a **schema** is unchanged by Unity Catalog; schemas contain data objects like tables, views, and user-defined functions).
-- MAGIC
-- MAGIC To deal with this additional level, complete table/view references in Unity Catalog use a three-level namespace. The following query exemplifies this:
-- MAGIC
-- MAGIC     SELECT * FROM mycatalog.myschema.mytable;
-- MAGIC
-- MAGIC This can be handy in many use cases. For example:
-- MAGIC
-- MAGIC * Separating data relating to business units within your organization (sales, marketing, human resources, etc)
-- MAGIC * Satisfying SDLC requirements (dev, staging, prod, etc)
-- MAGIC * Establishing sandboxes containing temporary datasets for internal use

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Create a new catalog
-- MAGIC In the original course, every student created a new catalog in the metastore with a unique name. In Databricks Free Edition you work in the default catalog, **`workspace`**, and creating additional catalogs is typically not possible (a catalog needs a managed storage location that Free Edition does not let you configure). Instead, we will isolate our objects in their own schema within `workspace`.
-- MAGIC
-- MAGIC In a workspace where you are allowed to create catalogs, the statement would look like this (the catalog name is only an example):

-- COMMAND ----------

-- CREATE CATALOG IF NOT EXISTS my_new_catalog

-- COMMAND ----------

-- MAGIC %md
-- MAGIC Run the statement below to list the catalogs available to you and confirm that the **`workspace`** catalog exists. You can also click the **Catalog** icon in the left sidebar to browse it.

-- COMMAND ----------

SHOW CATALOGS

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Select a default catalog
-- MAGIC
-- MAGIC SQL developers will probably also be familiar with the **`USE`** statement to select a default schema, thereby shortening queries by not having to specify it all the time. To extend this convenience while dealing with the extra level in the namespace, Unity Catalog augments the language with two additional statements, shown in the examples below:
-- MAGIC
-- MAGIC     USE CATALOG mycatalog;
-- MAGIC     USE SCHEMA myschema;  
-- MAGIC     
-- MAGIC Let's select the **`workspace`** catalog as the default. Now, any schema references will be assumed to be in this catalog unless explicitly overridden by a catalog reference.

-- COMMAND ----------

USE CATALOG workspace

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Create and use a new schema
-- MAGIC Next, let's create a schema in the catalog. Because the `workspace` catalog is not dedicated to this lesson, we give the schema a distinctive name, **`dea_uc_demo`**, and set it as the default schema. Now, any data references will be assumed to be in the catalog and schema we selected, unless explicitely overridden by a two- or three-level reference.
-- MAGIC
-- MAGIC Run the code below, and click the **Catalog** icon in the left sidebar to confirm this schema was created in the `workspace` catalog.

-- COMMAND ----------

CREATE SCHEMA IF NOT EXISTS dea_uc_demo;
USE SCHEMA dea_uc_demo

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Set up tables and views
-- MAGIC
-- MAGIC With all the necessary containment in place, let's set up tables and views. For this example, we'll use mock data to create and populate a *silver* managed table with synthetic patient heart rate data and a *gold* view that averages heart rate data per patient on a daily basis.
-- MAGIC
-- MAGIC Run the cells below, and click the **Catalog** icon in the left sidebar to explore the contents of the *dea_uc_demo* schema. Note that we don't need to specify three levels when specifying the table or view names below, since we selected a default catalog and schema.

-- COMMAND ----------

CREATE OR REPLACE TABLE heartrate_device (device_id INT, mrn STRING, name STRING, time TIMESTAMP, heartrate DOUBLE);

INSERT INTO heartrate_device VALUES
  (23, '40580129', 'Nicholas Spears', TIMESTAMP '2020-02-01 00:01:58', 54.0122153343),
  (17, '52804177', 'Lynn Russell', TIMESTAMP '2020-02-01 00:02:55', 92.5136468131),
  (37, '65300842', 'Samuel Hughes', TIMESTAMP '2020-02-01 00:08:58', 52.1354807863),
  (23, '40580129', 'Nicholas Spears', TIMESTAMP '2020-02-01 00:16:51', 54.6477014191),
  (17, '52804177', 'Lynn Russell', TIMESTAMP '2020-02-01 00:18:08', 95.033344842),
  (37, '65300842', 'Samuel Hughes', TIMESTAMP '2020-02-01 00:23:58', 57.3391541312),
  (23, '40580129', 'Nicholas Spears', TIMESTAMP '2020-02-01 00:31:58', 56.6165053697),
  (17, '52804177', 'Lynn Russell', TIMESTAMP '2020-02-01 00:32:56', 94.8134313932),
  (37, '65300842', 'Samuel Hughes', TIMESTAMP '2020-02-01 00:38:54', 56.2469995332),
  (23, '40580129', 'Nicholas Spears', TIMESTAMP '2020-02-01 00:46:57', 54.8372685558);
  
SELECT * FROM heartrate_device

-- COMMAND ----------

CREATE OR REPLACE VIEW agg_heartrate AS (
  SELECT mrn, name, MEAN(heartrate) avg_heartrate, DATE_TRUNC("DD", time) date
  FROM heartrate_device
  GROUP BY mrn, name, DATE_TRUNC("DD", time)
);
SELECT * FROM agg_heartrate

-- COMMAND ----------

-- MAGIC %md
-- MAGIC Querying the table above works as expected since we are the data owner. That is, we have ownership of the data object we're querying. Querying the view also works because we are the owner of both the view and the table it's referencing. Thus, no object-level permissions are required to access these resources.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Create the _Analysts_ Group
-- MAGIC
-- MAGIC In order to grant access to a specific group of users, we need to create that group and then set permission levels. In order to do this, you would need admin acess to your workspace (and, for Unity Catalog groups, to the account console).
-- MAGIC
-- MAGIC Databricks Free Edition has a single user and no account console, so we cannot create the *analysts* group or a second user here. The `GRANT` statements for *analysts* below are therefore shown as comments. To still see grants in action, we will grant access to the built-in **`account users`** group (every user of the account) in guarded cells; they report a message instead of failing if your workspace does not allow them.

-- COMMAND ----------

-- MAGIC %md ## Grant access to data objects
-- MAGIC
-- MAGIC Unity Catalog employs an explicit permission model by default; no permissions are implied or inherited from containing elements. Therefore, in order to access any data objects, users will need **USAGE** permission on all containing elements; that is, the containing schema and catalog.
-- MAGIC
-- MAGIC Now let's allow members of the *analysts* group to query the *gold* view. In order to do this, we need to grant the following permissions:
-- MAGIC 1. USAGE on the catalog and schema
-- MAGIC 1. SELECT on the data object (e.g. view)
-- MAGIC
-- MAGIC The statements for the *analysts* group are shown below as comments (a second principal is required to benefit from them):

-- COMMAND ----------

-- GRANT USAGE ON CATALOG workspace TO analysts;
-- GRANT USAGE ON SCHEMA dea_uc_demo TO analysts;
-- GRANT SELECT ON VIEW agg_heartrate to analysts

-- COMMAND ----------

-- MAGIC %md
-- MAGIC The next cell issues the schema-level and view-level grants to the built-in **`account users`** group instead. We deliberately do **not** grant **USAGE** on the shared `workspace` catalog, so nobody else gains access to it. The cell never fails: if your workspace does not permit the statement, it prints the reason.

-- COMMAND ----------

-- MAGIC %python
-- MAGIC try_sql("GRANT USAGE ON SCHEMA workspace.dea_uc_demo TO `account users`")
-- MAGIC try_sql("GRANT SELECT ON VIEW workspace.dea_uc_demo.agg_heartrate TO `account users`")

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Query the view as an analyst
-- MAGIC
-- MAGIC > **⚠️ This section may be outdated.** Databricks SQL no longer has a separate *SQL persona* and *Queries* page (queries are created in the SQL editor), and a second user cannot be created in Databricks Free Edition. See the current documentation: [Databricks SQL](https://docs.databricks.com/aws/en/sql/).
-- MAGIC
-- MAGIC With a data object hierarchy and all the appropriate grants in place, the original lesson attempts to perform a query on the *gold* view as a different user: a member of the *analysts* group. That part **cannot be performed in Databricks Free Edition**; read it as a description of what would happen.
-- MAGIC
-- MAGIC In that section, the instructor ran queries as that user to verify the configuration and observe the impact when changes are made. To prepare, a separate browser session was used to log in to Databricks as the analyst (a private session or a different browser profile, not a new tab in the same session, which would lead to login conflicts), and a SQL warehouse was selected in the SQL editor.
-- MAGIC
-- MAGIC The following cell generates a fully qualified query statement that specifies all three levels for the view, since the analyst's session doesn't have a default catalog and schema set up. Since all appropriate grants are in place for analysts to access the view, the output of this query would resemble what we saw earlier when querying the *gold* view.

-- COMMAND ----------

SELECT "SELECT * FROM workspace.dea_uc_demo.agg_heartrate" AS Query

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Query the table as an analyst
-- MAGIC Back in the same query in the analyst's SQL session, replacing *gold* with *silver* and running the query would fail, because we never set up permissions on the *silver* table. 
-- MAGIC
-- MAGIC Querying *gold* works because the query represented by a view is essentially executed as the owner of the view. This important property enables some interesting security use cases; in this way, views can provide users with a restricted view of sensitive data, without providing access to the underlying data itself. We will see more of this shortly.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Create and grant access to a user-defined function
-- MAGIC
-- MAGIC Unity Catalog is capable of managing user-defined functions within schemas as well. The code below sets up a simple function that masks all but the last two characters of a string, and then tries it out. Once again, we are the data owner so no grants are required.
-- MAGIC
-- MAGIC Note: the function is named **`mask_text`**. Databricks has a built-in function called **`mask`**, and built-in functions take precedence over functions stored in a schema, so a user-defined function called `mask` could not be called without qualifying its name.

-- COMMAND ----------

CREATE OR REPLACE FUNCTION mask_text(x STRING)
  RETURNS STRING
  RETURN CONCAT(REPEAT("*", LENGTH(x) - 2), RIGHT(x, 2));

SELECT mask_text('sensitive data') AS data

-- COMMAND ----------

-- MAGIC %md
-- MAGIC To allow members of the *analysts* group to run our function, they need **EXECUTE** on the function, along with the requisite **USAGE** grants on the schema and catalog that we've mentioned before.

-- COMMAND ----------

-- GRANT EXECUTE ON FUNCTION mask_text to analysts

-- COMMAND ----------

-- MAGIC %python
-- MAGIC try_sql("GRANT EXECUTE ON FUNCTION workspace.dea_uc_demo.mask_text TO `account users`")

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Run a function as an analyst
-- MAGIC
-- MAGIC As an analyst, you would paste the fully qualified query statement generated below into a new query to run this function. Since all appropriate grants are in place for analysts to access the function, the output would resemble what we just saw above.

-- COMMAND ----------

SELECT "SELECT workspace.dea_uc_demo.mask_text('sensitive data') AS data" AS Query

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Protect table columns and rows with dynamic views
-- MAGIC
-- MAGIC We have seen that Unity Catalog's treatment of views provides the ability for views to protect access to tables; users can be granted access to views that manipulate, transform, or obscure data from a source table, without needing to provide direct access to the source table.
-- MAGIC
-- MAGIC Dynamic views provide the ability to do fine-grained access control of columns and rows within a table, conditional on the principal running the query. Dynamic views are an extension to standard views that allow us to do thing like:
-- MAGIC * partially obscure column values or redact them entirely
-- MAGIC * omit rows based on specific criteria
-- MAGIC
-- MAGIC Access control with dynamic views is achieved through the use of functions within the definition of the view. These functions include:
-- MAGIC * **`current_user()`**: returns the email address of the user querying the view
-- MAGIC * **`is_account_group_member()`**: returns TRUE if the user querying the view is a member of the specified group
-- MAGIC
-- MAGIC Note: please refrain from using the legacy function **`is_member()`**, which references workspace-level groups. This is not good practice in the context of Unity Catalog.
-- MAGIC
-- MAGIC Both functions work in Databricks Free Edition. Run the cell below to see what they return for you. You are not a member of an *analysts* group, so the second value is **false**: the views below will show you everything, exactly as described in the original lesson.

-- COMMAND ----------

SELECT current_user() AS me, is_account_group_member('analysts') AS in_analysts_group

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Redact columns
-- MAGIC
-- MAGIC Suppose we want analysts to be able to see aggregated data trends from the *gold* view, but we don't want to disclose patient PII. Let's redefine the view to redact the *mrn* and *name* columns using the **`is_account_group_member()`**.
-- MAGIC
-- MAGIC Note: this is a simple training example that doesn't necessarily align with general best practices. For a production system, a more secure approach would be to redact column values for all users who are *not* members of a specific group.

-- COMMAND ----------

CREATE OR REPLACE VIEW agg_heartrate AS
SELECT
  CASE WHEN
    is_account_group_member('analysts') THEN 'REDACTED'
    ELSE mrn
  END AS mrn,
  CASE WHEN
    is_account_group_member('analysts') THEN 'REDACTED'
    ELSE name
  END AS name,
  MEAN(heartrate) avg_heartrate,
  DATE_TRUNC("DD", time) date
  FROM heartrate_device
  GROUP BY mrn, name, DATE_TRUNC("DD", time)

-- COMMAND ----------

-- MAGIC %md Re-issue the grant.

-- COMMAND ----------

-- GRANT SELECT ON VIEW agg_heartrate to analysts

-- COMMAND ----------

-- MAGIC %python
-- MAGIC try_sql("GRANT SELECT ON VIEW workspace.dea_uc_demo.agg_heartrate TO `account users`")

-- COMMAND ----------

-- MAGIC %md
-- MAGIC Let's query the view.

-- COMMAND ----------

SELECT * FROM agg_heartrate

-- COMMAND ----------

-- MAGIC %md
-- MAGIC For us, this yields unfiltered output since we are not a member of the *analysts* group. 
-- MAGIC
-- MAGIC As an analyst, rerunning the query on the *gold* view would show that the *mrn* and *name* column values have been redacted. Run the cell below to generate the query the analyst would run.

-- COMMAND ----------

SELECT "SELECT * FROM workspace.dea_uc_demo.agg_heartrate" AS Query

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Restrict rows
-- MAGIC
-- MAGIC Now let's suppose we want a view that, rather than aggregating and redacting columns, simply filters out rows from the source. Let's  apply the same **`is_account_group_member()`** function to create a view that passes through only rows whose *device_id* is less than 30. Row filtering is done by applying the conditional as a **`WHERE`** clause.

-- COMMAND ----------

CREATE OR REPLACE VIEW agg_heartrate AS
SELECT
  mrn,
  time,
  device_id,
  heartrate
FROM heartrate_device
WHERE
  CASE WHEN
    is_account_group_member('analysts') THEN device_id < 30
    ELSE TRUE
  END

-- COMMAND ----------

-- MAGIC %md Re-issue the grant.

-- COMMAND ----------

-- GRANT SELECT ON VIEW agg_heartrate to analysts

-- COMMAND ----------

-- MAGIC %python
-- MAGIC try_sql("GRANT SELECT ON VIEW workspace.dea_uc_demo.agg_heartrate TO `account users`")

-- COMMAND ----------

SELECT * FROM agg_heartrate

-- COMMAND ----------

-- MAGIC %md
-- MAGIC For us, this displays all ten records. As an analyst, rerunning the query on the *gold* view would show that three records are missing. Those records contain the value 37 for *device_id*, which is caught by the filter.
-- MAGIC
-- MAGIC Since we cannot log in as an analyst, the following query reproduces what the analyst would see by applying the analyst branch of the filter directly to the source table. It returns seven records.

-- COMMAND ----------

SELECT mrn, time, device_id, heartrate
FROM heartrate_device
WHERE device_id < 30

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Data masking
-- MAGIC One final use case for dynamic views is data masking, or partially obscuring data. In the first example, we redacted columns entirely. Masking is similar in principle except we are displaying some of the data rather than replacing it entirely. And for this simple example, we'll leverage the *mask_text()* user-defined function that we created earlier to mask the *mrn* column for our analysts, though SQL provides a fairly comprehensive library of built-in data manipulation functions that can be leveraged to mask data in a number of different ways. It's good practice to leverage those when you can.

-- COMMAND ----------

CREATE OR REPLACE VIEW agg_heartrate AS
SELECT
  CASE WHEN
    is_account_group_member('analysts') THEN mask_text(mrn)
    ELSE mrn
  END AS mrn,
  time,
  device_id,
  heartrate
FROM heartrate_device
WHERE
  CASE WHEN
    is_account_group_member('analysts') THEN device_id < 30
    ELSE TRUE
  END

-- COMMAND ----------

-- MAGIC %md Re-issue the grant.

-- COMMAND ----------

-- GRANT SELECT ON VIEW agg_heartrate to analysts

-- COMMAND ----------

-- MAGIC %python
-- MAGIC try_sql("GRANT SELECT ON VIEW workspace.dea_uc_demo.agg_heartrate TO `account users`")

-- COMMAND ----------

SELECT * FROM agg_heartrate

-- COMMAND ----------

-- MAGIC %md
-- MAGIC For us, this displays undisturbed records. As an analyst, rerunning the query on the *gold* view would show all values in the *mrn* column masked. The following query reproduces the analyst's result:

-- COMMAND ----------

SELECT mask_text(mrn) AS mrn, time, device_id, heartrate
FROM heartrate_device
WHERE device_id < 30

-- COMMAND ----------

-- MAGIC %md
-- MAGIC
-- MAGIC ## Explore objects
-- MAGIC
-- MAGIC Let's explore some SQL statements to examine our data objects and permissions. Let's begin by taking stock of the objects we have in the *dea_uc_demo* schema.

-- COMMAND ----------

SHOW TABLES

-- COMMAND ----------

SHOW VIEWS

-- COMMAND ----------

-- MAGIC %md
-- MAGIC In the above two statements, we didn't specify a schema since we are relying on the defaults we selected. Alternatively, we could have been more explicit using a statement like **`SHOW TABLES IN dea_uc_demo`**.
-- MAGIC
-- MAGIC Now let's step up a level in the hierarchy and take inventory of the schemas in our catalog. Once again, we are leveraging the fact that we have a default catalog selected. If we wanted to be more explicit, we could use something like **`SHOW SCHEMAS IN workspace`**.

-- COMMAND ----------

SHOW SCHEMAS

-- COMMAND ----------

-- MAGIC %md
-- MAGIC The *dea_uc_demo* schema, of course, is the one we created earlier. The *dea_course* and *dea_datasets* schemas belong to the course setup, and the *default* schema is created by default as per SQL conventions when a catalog is created.
-- MAGIC
-- MAGIC Finally, let's list the catalogs in our metastore.

-- COMMAND ----------

SHOW CATALOGS

-- COMMAND ----------

-- MAGIC %md
-- MAGIC The list depends on your workspace. In Databricks Free Edition you will typically see:
-- MAGIC * *workspace*, the default catalog, in which we created our schema.
-- MAGIC * *samples*, a catalog that presents example datasets provided by Databricks.
-- MAGIC * *system*, which exposes system tables (audit, lineage, billing and more) when enabled for your workspace.
-- MAGIC
-- MAGIC Unlike in the original course, there is no *hive_metastore* catalog (the legacy workspace-local Hive metastore is not available on serverless compute in Free Edition), and the *main* catalog is not created by default in newer workspaces.
-- MAGIC
-- MAGIC There may be more catalogs present depending on the historical activity in your metastore.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Explore permissions
-- MAGIC
-- MAGIC Now let's explore permissions using **`SHOW GRANTS`**, starting with the *gold* view and working our way up. As the owner of these objects, you are allowed to see their grants. If the `account users` grants above were skipped, the results below are simply empty.

-- COMMAND ----------

SHOW GRANTS ON VIEW agg_heartrate

-- COMMAND ----------

-- MAGIC %md
-- MAGIC In the original lesson there is only the **SELECT** grant for *analysts* that we set up. Here you should see the **SELECT** grant for `account users`. Now let's check the grants on *silver*.

-- COMMAND ----------

SHOW GRANTS ON TABLE heartrate_device

-- COMMAND ----------

-- MAGIC %md
-- MAGIC There are no grants on this table currently. Only we, the data owner, can access this table directly. Anyone with permission to access the *gold* view, for which we are also the data owner, has the ability to access this table indirectly.
-- MAGIC
-- MAGIC Now let's look at the containing schema.

-- COMMAND ----------

SHOW GRANTS ON SCHEMA dea_uc_demo

-- COMMAND ----------

-- MAGIC %md
-- MAGIC Currently we see the **USAGE** grant we set up earlier.
-- MAGIC
-- MAGIC Now let's examine the catalog. Viewing the grants of the shared `workspace` catalog requires privileges that you may not have, so the statement is run in a guarded cell.

-- COMMAND ----------

-- MAGIC %python
-- MAGIC try_sql("SHOW GRANTS ON CATALOG workspace", show=True)

-- COMMAND ----------

-- MAGIC %md
-- MAGIC In the original lesson we would see the **USAGE** grant for *analysts* that we granted moments ago. Here we did not grant anything on the catalog, so you will see only the grants that exist by default in your workspace (if any are visible to you).

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Revoke access
-- MAGIC
-- MAGIC No data governance platform would be complete without the ability to revoke previously issued grants. Let's start by examining access to the *mask_text()* function.

-- COMMAND ----------

SHOW GRANTS ON FUNCTION mask_text

-- COMMAND ----------

-- MAGIC %md
-- MAGIC Now let's revoke this grant.

-- COMMAND ----------

-- REVOKE EXECUTE ON FUNCTION mask_text FROM analysts

-- COMMAND ----------

-- MAGIC %python
-- MAGIC try_sql("REVOKE EXECUTE ON FUNCTION workspace.dea_uc_demo.mask_text FROM `account users`")

-- COMMAND ----------

-- MAGIC %md
-- MAGIC Now let's re-examine the access, which will now be empty.

-- COMMAND ----------

SHOW GRANTS ON FUNCTION mask_text

-- COMMAND ----------

-- MAGIC %md
-- MAGIC As an analyst, re-running the query against the *gold* view would still work as it did before. Does this surprise you? Why or why not?
-- MAGIC
-- MAGIC Remember that the view is effectively running as its owner, who also happens to own the function and the source table. Just like the analyst didn't require direct access to the table being queried since the view owner has ownership of the table, the function continues to work for the same reason.
-- MAGIC
-- MAGIC Now let's try something different. Let's break the permission chain by revoking **USAGE** on the catalog. This statement is shown as a comment because we never granted **USAGE** on the catalog.

-- COMMAND ----------

-- REVOKE USAGE ON CATALOG workspace FROM analysts

-- COMMAND ----------

-- MAGIC %md
-- MAGIC As the analyst, re-running the *gold* query would now fail: even though the analyst has proper permissions on the view and schema, the missing privilege higher up in the hierarchy breaks access to this resource. This illustrates Unity Catalog's explicit permission model in action: no permissions are implied or inherited.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Clean up
-- MAGIC Let's run the following cells to remove the schema that we created earlier. The **`CASCADE`** qualifier will remove the schema along with any contained elements (and the grants on them).

-- COMMAND ----------

DROP SCHEMA IF EXISTS workspace.dea_uc_demo CASCADE;

-- COMMAND ----------

-- MAGIC %python
-- MAGIC DA.cleanup()

-- COMMAND ----------

-- MAGIC %md-sandbox
-- MAGIC &copy; 2023 Databricks, Inc. All rights reserved.<br/>
-- MAGIC Apache, Apache Spark, Spark and the Spark logo are trademarks of the <a href="https://www.apache.org/">Apache Software Foundation</a>.<br/>
-- MAGIC <br/>
-- MAGIC <a href="https://databricks.com/privacy-policy">Privacy Policy</a> | <a href="https://databricks.com/terms-of-use">Terms of Use</a> | <a href="https://help.databricks.com/">Support</a>
