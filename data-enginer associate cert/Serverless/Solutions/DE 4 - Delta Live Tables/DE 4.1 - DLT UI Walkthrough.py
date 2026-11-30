# Databricks notebook source
# MAGIC %md-sandbox
# MAGIC
# MAGIC <div style="text-align: center; line-height: 0; padding-top: 9px;">
# MAGIC   <img src="https://databricks.com/wp-content/uploads/2018/03/db-academy-rgb-1200px.png" alt="Databricks Learning" style="width: 600px">
# MAGIC </div>

# COMMAND ----------

# MAGIC %md
# MAGIC # Using the Lakeflow Spark Declarative Pipelines UI (formerly the Delta Live Tables UI)
# MAGIC
# MAGIC This demo will explore the pipelines UI. By the end of this lesson you will be able to: 
# MAGIC
# MAGIC * Deploy a pipeline
# MAGIC * Explore the resultant DAG
# MAGIC * Execute an update of the pipeline

# COMMAND ----------

# MAGIC %md
# MAGIC > **⚠️ This section may be outdated.** Delta Live Tables (DLT) is now Lakeflow Spark Declarative Pipelines: pipelines live under **Jobs & Pipelines** and are edited in the Lakeflow Pipelines Editor, the cluster policy and storage location settings are not used by serverless pipelines (which always run with the Advanced product edition), and the exact wording and layout of the UI may differ from the steps below. See the current documentation: [Configure pipelines](https://docs.databricks.com/aws/en/ldp/configure-pipeline).
# MAGIC
# MAGIC > **Serverless version:** in Databricks Free Edition pipelines run on serverless compute only, you can have one active pipeline per pipeline type, and the pipeline publishes its tables to a Unity Catalog schema (`workspace.dea_course`), so there is no cluster policy, `spark.master` setting, or storage location to configure. You create the pipeline manually; there is no helper that creates or starts it for you.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Classroom Setup
# MAGIC
# MAGIC Run the following cell to configure your working environment for this course.

# COMMAND ----------

# MAGIC %run ./Includes/Classroom-Setup-04.1

# COMMAND ----------

# MAGIC %md ## Generate Pipeline Configuration
# MAGIC Configuring this pipeline will require parameters unique to a given user.
# MAGIC
# MAGIC In the code cell below, specify which language to use by uncommenting the appropriate line.
# MAGIC
# MAGIC Then, run the cell to print out values you'll use to configure your pipeline in subsequent steps.

# COMMAND ----------

pipeline_language = "SQL"
#pipeline_language = "Python"

DA.print_pipeline_config(pipeline_language)

# COMMAND ----------

# MAGIC %md
# MAGIC In this lesson, we deploy a pipeline with a single notebook, specified as Notebook #1 in the cell output above. 
# MAGIC
# MAGIC <img src="https://files.training.databricks.com/images/icon_hint_24.png"> **HINT:**  You'll want to refer back to the paths above when we add Notebook #2 and #3 to the pipeline in later lessons.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create and Configure a Pipeline
# MAGIC
# MAGIC Let's start by creating a pipeline with a single notebook (Notebook #1).
# MAGIC
# MAGIC Steps:
# MAGIC 1. Click **Jobs & Pipelines** in the sidebar, click **New**, and select **ETL pipeline**. 
# MAGIC 2. Enter the **Pipeline Name** provided above, then set the default **catalog** and **schema** of the pipeline to the **Default Catalog** and **Default / Target Schema** provided above (`workspace` and `dea_course`).
# MAGIC 3. Choose **Add existing assets** to associate the pipeline with existing code, and select the notebook **Notebook #1 Path** provided above as the pipeline's source code. Select the notebook itself, not its folder: the folder also contains the notebooks that we add to the pipeline in later lessons.
# MAGIC 4. Open the pipeline **Settings** and configure the pipeline as specified below. You'll need the values provided in the cell output above for this step.
# MAGIC
# MAGIC | Setting | Instructions |
# MAGIC |--|--|
# MAGIC | Pipeline name | Enter the **Pipeline Name** provided above |
# MAGIC | Default catalog | Choose the **Default Catalog** provided above |
# MAGIC | Default schema | Enter the **Default / Target Schema** provided above; the pipeline publishes its tables to this schema |
# MAGIC | Compute | Choose **Serverless** (the default, and the only option in Free Edition) |
# MAGIC | Pipeline mode | Choose **Triggered** |
# MAGIC | Source code | Make sure the **Notebook # 1 Path** provided above is the only source code file |
# MAGIC | Configuration | Click **Add configuration** to input the **Key** and **Value** from the table below |
# MAGIC | Channel | Choose **Current** to use the current runtime version |
# MAGIC
# MAGIC | Configuration | Key                 | Value                                      |
# MAGIC | ------------- | ------------------- | ------------------------------------------ |
# MAGIC | #1            | **`source`** | Enter the **Configuration Value** (source path) provided above |
# MAGIC
# MAGIC <br>
# MAGIC
# MAGIC 5. Save the settings.
# MAGIC 6. If the UI offers a **Development** / **Production** mode, choose **Development**.

# COMMAND ----------

# MAGIC %md
# MAGIC #### Additional Notes on Pipeline Configuration
# MAGIC Here are a few notes regarding the pipeline settings above:
# MAGIC
# MAGIC - **Pipeline mode** - This specifies how the pipeline will be run. Choose the mode based on latency and cost requirements.
# MAGIC   - `Triggered` pipelines run once and then shut down until the next manual or scheduled update.
# MAGIC   - `Continuous` pipelines run continuously, ingesting new data as it arrives.
# MAGIC - **Source code** - Even though this document is a standard Databricks Notebook, the SQL syntax is specialized to pipeline table declarations. We will be exploring the syntax in the exercise that follows.
# MAGIC - **Default catalog and schema** - Datasets that are not qualified with a catalog or schema in your code are read from and written to this catalog and schema, so the tables of this pipeline are registered in Unity Catalog as `workspace.dea_course.<table_name>`. Pipelines no longer need a storage location: the data files are managed by Unity Catalog. See <a href="https://docs.databricks.com/aws/en/ldp/target-schema" target="_blank">documentation</a> for more information on this option.
# MAGIC - **Compute** - Serverless pipelines do not have cluster, worker, or Photon settings; Databricks manages the compute. This replaces the policy, cluster mode, workers, and **spark.master** settings of the classic compute version of this lesson.
# MAGIC - **source** - These keys are caps sensitive. Make sure you've got all lower case letters for the word "source"!

# COMMAND ----------

# MAGIC %md
# MAGIC ## Run a Pipeline
# MAGIC
# MAGIC With a pipeline created, you will now run the pipeline.
# MAGIC
# MAGIC 1. Click **Run pipeline** (in older versions of the UI, **Start**). Runs that you start while developing the pipeline in the editor are intended for fast, iterative development: they let you identify and fix errors quickly. Refer to the <a href="https://docs.databricks.com/aws/en/ldp/updates" target="_blank">documentation</a> for more information about pipeline updates.
# MAGIC
# MAGIC The initial run will take a few minutes while serverless compute is provisioned. Subsequent runs will be appreciably quicker.
# MAGIC
# MAGIC Note: Free Edition allows one active pipeline per pipeline type. If an update of another pipeline is still running (for example, from another module), stop it first.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Explore the DAG
# MAGIC
# MAGIC As the pipeline completes, the execution flow is graphed. 
# MAGIC
# MAGIC Selecting the tables reviews the details.
# MAGIC
# MAGIC Select **orders_silver**. Notice the results reported in the **Data Quality** section (the expectation results of the update). 
# MAGIC
# MAGIC With each triggered update, all newly arriving data will be processed through your pipeline. Metrics will always be reported for current run.

# COMMAND ----------

# MAGIC %md
# MAGIC Once the update has finished, run the cell below to check that the tables of the pipeline exist in the schema `workspace.dea_course`.

# COMMAND ----------

DA.validate_pipeline_output("orders")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Land another batch of data
# MAGIC
# MAGIC Run the cell below to land more data in the source directory, then manually trigger a pipeline update.

# COMMAND ----------

DA.dlt_data_factory.load()

# COMMAND ----------

# MAGIC %md
# MAGIC As we continue through the course, you can return to this notebook and use the method provided above to land new data. The source data consists of 10 batches in total; once all of them are landed, the method reports that the data source is exhausted.
# MAGIC
# MAGIC Running this entire notebook again will delete the schema `workspace.dea_course`, which contains the tables published by your pipeline and the landed source files. If you do this, delete your pipeline and create it again (or start the next update with a full refresh of all tables).
# MAGIC
# MAGIC If you get disconnected from your compute or have some other event where you wish to land more data without deleting things, refer to the <a href="$./DE 4.99 - Land New Data" target="_blank">DE 4.99 - Land New Data</a> notebook.

# COMMAND ----------

# MAGIC %md-sandbox
# MAGIC &copy; 2023 Databricks, Inc. All rights reserved.<br/>
# MAGIC Apache, Apache Spark, Spark and the Spark logo are trademarks of the <a href="https://www.apache.org/">Apache Software Foundation</a>.<br/>
# MAGIC <br/>
# MAGIC <a href="https://databricks.com/privacy-policy">Privacy Policy</a> | <a href="https://databricks.com/terms-of-use">Terms of Use</a> | <a href="https://help.databricks.com/">Support</a>
