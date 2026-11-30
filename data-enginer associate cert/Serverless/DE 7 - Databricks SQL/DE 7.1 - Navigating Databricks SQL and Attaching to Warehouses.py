# Databricks notebook source
# MAGIC %md-sandbox
# MAGIC
# MAGIC <div style="text-align: center; line-height: 0; padding-top: 9px;">
# MAGIC   <img src="https://databricks.com/wp-content/uploads/2018/03/db-academy-rgb-1200px.png" alt="Databricks Learning" style="width: 600px">
# MAGIC </div>

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC
# MAGIC # Navigating Databricks SQL and Attaching to SQL Warehouses
# MAGIC
# MAGIC > **Serverless version:** this lesson is a UI walkthrough and contains no code. In Databricks Free Edition you get exactly one SQL warehouse (serverless, `2X-Small`) that you cannot resize or add to, so the warehouse-creation steps were replaced by checking the existing one.
# MAGIC
# MAGIC > **⚠️ This lesson may be outdated.** Databricks SQL has been reorganized since this lesson was recorded: the SQL editor replaces *Queries*, legacy dashboards were superseded by AI/BI dashboards (with Genie for natural-language questions), and the SQL warehouses page and sidebar layout changed. Menu names and button positions below may differ from what you see. See the current documentation: [Databricks SQL](https://docs.databricks.com/aws/en/sql/), [SQL warehouses](https://docs.databricks.com/aws/en/compute/sql-warehouse/) and [AI/BI dashboards](https://docs.databricks.com/aws/en/dashboards/).

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC ## Navigate to Databricks SQL and Make Sure a SQL Warehouse Is Available
# MAGIC
# MAGIC > **⚠️ This section may be outdated.** The SQL persona switcher below the Databricks logo no longer exists; Databricks SQL features (SQL Editor, Dashboards, Alerts, Query History, SQL Warehouses) are listed directly in the workspace sidebar. See the current documentation: [SQL warehouses](https://docs.databricks.com/aws/en/compute/sql-warehouse/).
# MAGIC
# MAGIC * Navigate to Databricks SQL  
# MAGIC   * In the workspace sidebar, locate the **SQL** section (**SQL Editor**, **Queries**, **Dashboards**, **Alerts**, **Query History**, **SQL Warehouses**; the exact entries depend on the workspace layout)
# MAGIC * Make sure a SQL warehouse is on and accessible
# MAGIC   * Navigate to **SQL Warehouses** in the sidebar (or **Compute** > **SQL warehouses**)
# MAGIC   * Databricks Free Edition provides **one** serverless SQL warehouse limited to the `2X-Small` size (typically named **Serverless Starter Warehouse**). You cannot create additional warehouses or change its size; see [Databricks Free Edition limitations](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations)
# MAGIC   * If the warehouse has the State **`Running`**, you'll use this SQL warehouse
# MAGIC   * If it is **`Stopped`**, click the **`Start`** button, or simply run a query in the SQL editor; serverless warehouses start within seconds and stop automatically when idle
# MAGIC   * On a workspace other than Free Edition where no SQL warehouse exists and you have the option, click **`Create SQL Warehouse`**; name it something you'll recognize and set the size to 2X-Small. Leave all other options as default. If you have no way to create or attach to a SQL warehouse, you'll need to contact a workspace administrator and request access to compute resources in Databricks SQL to continue.

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC ## Import a Sample Dashboard
# MAGIC
# MAGIC > **⚠️ This section may be outdated.** The *Sample dashboards* tile on the Databricks SQL home page was replaced by the samples gallery on the **Dashboards** page, and imported dashboards are now AI/BI dashboards. See the current documentation: [Tutorial: Use sample dashboards](https://docs.databricks.com/aws/en/sql/get-started/sample-dashboards).
# MAGIC
# MAGIC * Navigate to the **Dashboards** page in the sidebar
# MAGIC * Click **`View samples gallery`**
# MAGIC * Click **`Import`** in the **Retail Revenue & Supply Chain** tile
# MAGIC   * Assuming you have a SQL warehouse available, this should load a draft dashboard and immediately display results
# MAGIC   * Click **Refresh** (or **Run**) in the top right (the underlying data has not changed, but this is the button that would be used to pick up changes)
# MAGIC
# MAGIC ## Updating a DBSQL Dashboard
# MAGIC
# MAGIC * Use the sidebar to find **Dashboards**
# MAGIC   * Locate the sample dashboard you just loaded; it should be called **Retail Revenue & Supply Chain** and have your username as the owner. **NOTE**: the filters at the top of the list (for example **Created by me**) can serve as a shortcut to filter out other dashboards in the workspace
# MAGIC   * Click on the dashboard name to view it
# MAGIC * View the query behind the **Revenue by Order Priority** (formerly **Shifts in Pricing Priorities**) plot
# MAGIC   * In the draft dashboard, click the **Data** tab at the top left; every visualization is built from one of the *datasets* listed there. Alternatively, right-click the visualization and choose **Go to** the dataset
# MAGIC   * Click the dataset that feeds the plot to see its SQL
# MAGIC * Review the SQL code used to populate this plot
# MAGIC   * Note that 3 tier namespacing (`catalog.schema.table`, here `samples.tpch.*`) is used to identify the source table; this is how Unity Catalog addresses all tables. The `samples` catalog is available in every workspace and is read-only
# MAGIC   * Click **`Run`** to preview the results of the query
# MAGIC * Review the visualization
# MAGIC   * Go back to the canvas tab (**Untitled page**) and click the plot to open its configuration panel on the right
# MAGIC   * Explore how changing settings (chart type, X axis, Y axis, color / group by) impacts your visualization
# MAGIC   * Changes in a draft dashboard are saved automatically; you can undo a change with the keyboard shortcut or by reverting the setting
# MAGIC * Add a new visualization to the canvas
# MAGIC   * Click **Add a visualization** at the bottom of the canvas and drop the widget on the canvas
# MAGIC   * Select the dataset that feeds the **Revenue by Order Priority** plot
# MAGIC   * Create a bar chart
# MAGIC   * Set the **X axis** as **`Date`** (use the date field of the dataset)
# MAGIC   * Set the **Y axis** as **`Total Price`** (use the price field of the dataset, aggregated as **SUM**)
# MAGIC   * Set **Color / Group by** to **`Priority`**
# MAGIC   * Set the layout to **Stacked**
# MAGIC   * Leave all other settings as defaults
# MAGIC * Give the chart a title: **`Stacked Price`**
# MAGIC * You do not need an extra "add to dashboard" step: widgets are created directly on the dashboard canvas, so your change is visible immediately on the **Untitled page** tab

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC ## Create a New Query
# MAGIC
# MAGIC > **⚠️ This section may be outdated.** The *Queries* + *Schema Browser* flow was replaced by the SQL editor with a catalog browser, and a dashboard visualization is now built from a dataset defined in the dashboard's **Data** tab rather than by adding a saved query. See the current documentation: [SQL editor](https://docs.databricks.com/aws/en/sql/user/sql-editor/) and [Create an AI/BI dashboard](https://docs.databricks.com/aws/en/dashboards/tutorials/create-dashboard).
# MAGIC
# MAGIC * Use the sidebar to navigate to **SQL Editor** and create a new query (**Queries** > **Create query** in some layouts)
# MAGIC * Make sure you are connected to a SQL warehouse (the compute selector at the top of the editor). In the **catalog browser** on the left, expand the **`samples`** catalog. 
# MAGIC   * Select the **`tpch`** schema (formerly called "database")
# MAGIC   * Click on the **`partsupp`** table to get a preview of the schema
# MAGIC   * Use the table's menu (or drag the name) to insert the table name into your query text
# MAGIC * Write your first query:
# MAGIC   * **`SELECT * FROM`** the **`samples.tpch.partsupp`** table using the full name imported in the last step; click **Run** to preview results
# MAGIC   * Modify this query to **`GROUP BY ps_partkey`** and return the **`ps_partkey`** and **`sum(ps_availqty)`**; click **Run** to preview results
# MAGIC   * Update your query to alias the 2nd column to be named **`total_availqty`** and re-execute the query
# MAGIC * Save your query
# MAGIC   * Click the **Save** button near the top right of the editor
# MAGIC   * Give the query a name you'll remember
# MAGIC * Add the query to your dashboard
# MAGIC   * Open your **`Retail Revenue & Supply Chain`** dashboard in edit mode and open the **Data** tab
# MAGIC   * Click **Add SQL dataset**, paste your final query (`SELECT ps_partkey, sum(ps_availqty) AS total_availqty FROM samples.tpch.partsupp GROUP BY ps_partkey`) and click **Run**
# MAGIC   * Back on the canvas, add a visualization that uses this dataset (for example a bar chart with **`ps_partkey`** on the X axis and **`total_availqty`** on the Y axis; the table is large, so use a table widget or limit the rows with `ORDER BY total_availqty DESC LIMIT 20` if the chart is unreadable)
# MAGIC * Navigate back to your dashboard to view this change
# MAGIC   * If you wish to change the organization of visualizations, make sure the dashboard is in the **Draft** (edit) view; you'll be able to drag and resize visualizations

# COMMAND ----------

# MAGIC %md-sandbox
# MAGIC &copy; 2023 Databricks, Inc. All rights reserved.<br/>
# MAGIC Apache, Apache Spark, Spark and the Spark logo are trademarks of the <a href="https://www.apache.org/">Apache Software Foundation</a>.<br/>
# MAGIC <br/>
# MAGIC <a href="https://databricks.com/privacy-policy">Privacy Policy</a> | <a href="https://databricks.com/terms-of-use">Terms of Use</a> | <a href="https://help.databricks.com/">Support</a>
