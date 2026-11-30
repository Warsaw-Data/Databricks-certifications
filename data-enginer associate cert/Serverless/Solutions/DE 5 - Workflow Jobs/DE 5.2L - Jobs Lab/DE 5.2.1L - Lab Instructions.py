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
# MAGIC # Lab: Orchestrating Jobs with Lakeflow Jobs
# MAGIC
# MAGIC In this lab, you'll be configuring a multi-task job comprising of:
# MAGIC * A notebook that lands a new batch of data in a storage directory
# MAGIC * A Lakeflow Spark Declarative Pipelines (formerly Delta Live Tables, DLT) pipeline that processes this data through a series of tables
# MAGIC * A notebook that queries the gold table produced by this pipeline as well as various metrics output by the pipeline
# MAGIC
# MAGIC ## Learning Objectives
# MAGIC By the end of this lab, you should be able to:
# MAGIC * Schedule a notebook as a task in a Lakeflow Job
# MAGIC * Schedule a pipeline as a task in a Lakeflow Job
# MAGIC * Configure linear dependencies between tasks using the Jobs UI

# COMMAND ----------

# MAGIC %md
# MAGIC > **Serverless version:** jobs run on **serverless compute**, so there is no cluster to select. In Databricks Free Edition at most **5 job tasks** run at the same time and only **one pipeline** of a type can be active, so delete the job and the pipeline of lesson 5.1 before you start. The job and the pipeline are **created by hand in the UI**: the cells below print the values to enter. The streaming health data is synthetic: 12 files (one per day, `01.json` ... `12.json`) with the readings of 7 patients.
# MAGIC
# MAGIC > **⚠️ This section may be outdated.** Databricks Workflows is now Lakeflow Jobs, the **Workflows** entry of the sidebar is now **Jobs & Pipelines**, and Delta Live Tables is now Lakeflow Spark Declarative Pipelines. See the current documentation: [Lakeflow Jobs](https://docs.databricks.com/aws/en/jobs/).

# COMMAND ----------

# MAGIC %run ../Includes/Classroom-Setup-05.2.1L

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC
# MAGIC ## Land Initial Data
# MAGIC Seed the landing zone with some data before proceeding. 
# MAGIC
# MAGIC You will re-run this command to land additional data later.

# COMMAND ----------

DA.data_factory.load()

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC ## Generate Job Configuration
# MAGIC
# MAGIC Configuring this job will require parameters unique to a given user.
# MAGIC
# MAGIC Run the cell below to print out values you'll use to configure your job in subsequent steps.
# MAGIC
# MAGIC If a notebook path shows `<folder of this notebook>`, the folder could not be detected: select the notebook in the same folder as this one with the notebook navigator.

# COMMAND ----------

DA.print_job_config()

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC ## Configure Job with a Single Notebook Task
# MAGIC
# MAGIC Let's start by scheduling the first notebook.
# MAGIC
# MAGIC > **⚠️ This section may be outdated.** Jobs run on serverless compute and the Jobs UI has changed (**Jobs & Pipelines**, **Create** > **Job**, no cluster selection). See the current documentation: [Notebook task for jobs](https://docs.databricks.com/aws/en/jobs/tasks/notebook).
# MAGIC
# MAGIC Steps:
# MAGIC 1. Click **Jobs & Pipelines** in the sidebar, then click **Create** and choose **Job**.
# MAGIC 2. Configure the job and task as specified below. You'll need the values provided in the cell output above for this step.
# MAGIC
# MAGIC | Setting | Instructions |
# MAGIC |--|--|
# MAGIC | Task name | Enter **Batch-Job** |
# MAGIC | Type | Choose **Notebook** |
# MAGIC | Source | Choose **Workspace** |
# MAGIC | Path | Use the navigator to specify the **Batch Notebook Path** provided above (the `DE 5.2.2L - Batch Job` notebook) |
# MAGIC | Compute | Keep **Serverless** (the only option in Databricks Free Edition) |
# MAGIC | Job name | In the top-left of the screen, replace the default job name with the **Job Name** provided above (the name of the job, not of the task) |
# MAGIC
# MAGIC <br>
# MAGIC
# MAGIC 3. Click the **Create task** button.
# MAGIC 4. Click the blue **Run now** button in the top right to start the job.
# MAGIC
# MAGIC <img src="https://files.training.databricks.com/images/icon_note_24.png"> **Note**: In the original course the tasks ran on an all-purpose cluster, which is billed at a higher rate than job compute. On serverless compute there is no such choice.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Generate Pipeline
# MAGIC
# MAGIC > **⚠️ This section may be outdated.** Delta Live Tables is now Lakeflow Spark Declarative Pipelines; pipelines are created as **ETL pipelines** from **Jobs & Pipelines** and run on serverless compute with Unity Catalog. See the current documentation: [Configure pipelines](https://docs.databricks.com/aws/en/ldp/configure-pipeline).
# MAGIC
# MAGIC In this step, we'll add a pipeline to execute after the success of the task we configured above.
# MAGIC
# MAGIC To focus on jobs and not pipelines, the pipeline code is provided in the notebook `DE 5.2.3L - DLT Job`. In the original course a utility command created the pipeline for us; here you create it by hand with the settings printed below.

# COMMAND ----------

DA.print_pipeline_config()

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC Steps:
# MAGIC 1. Click **Jobs & Pipelines** in the sidebar, then click **Create** and choose **ETL pipeline**.
# MAGIC 1. Enter the **Pipeline name**, and set the **Default catalog** (`workspace`) and **Default schema** (`dea_course`) printed above.
# MAGIC 1. Choose **Add existing assets**. As the **Pipeline root folder** select the folder that contains the notebook `DE 5.2.3L - DLT Job`, and as **Source code paths** select that notebook. Click **Add**.
# MAGIC 1. Open the **Settings** of the pipeline and, under **Configuration**, add the two keys `datasets_path` and `source` with the values printed above. Click **Save**.
# MAGIC     - Alternatively, open the **JSON** view of the settings and paste the JSON printed above.
# MAGIC 1. Check that **Compute** is **Serverless** and that the pipeline is not **Continuous** (triggered mode).

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC ## Add a Pipeline Task
# MAGIC
# MAGIC > **⚠️ This section may be outdated.** The task type that was called **Delta Live Tables pipeline** is now **Pipeline**. See the current documentation: [Pipeline task for jobs](https://docs.databricks.com/aws/en/jobs/tasks/pipeline).
# MAGIC
# MAGIC Steps:
# MAGIC 1. On the Job details page, click the **Tasks** tab.
# MAGIC 1. Click **Add task** (the **+** at the bottom of the task graph) and choose **Pipeline**.
# MAGIC 1. Configure the task:
# MAGIC
# MAGIC | Setting | Instructions |
# MAGIC |--|--|
# MAGIC | Task name | Enter **DLT** |
# MAGIC | Type | Choose **Pipeline** |
# MAGIC | Pipeline | Choose the pipeline configured above |
# MAGIC | Depends on | Choose **Batch-Job**, which is the previous task we defined |
# MAGIC
# MAGIC <br>
# MAGIC
# MAGIC 4. Click the blue **Create task** button
# MAGIC     - You should now see a screen with 2 boxes and a downward arrow between them. 
# MAGIC     - Your **`Batch-Job`** task will be at the top, leading into your **`DLT`** task. 

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC
# MAGIC ## Add Another Notebook Task
# MAGIC
# MAGIC An additional notebook has been provided which queries some of the pipeline metrics (event log) and the gold table defined in the pipeline. We'll add this as a final task in our job.
# MAGIC
# MAGIC Steps:
# MAGIC 1. On the Job details page, click the **Tasks** tab, click **Add task** (the **+** at the bottom of the task graph) and choose **Notebook**.
# MAGIC 1. Configure the task:
# MAGIC
# MAGIC | Setting | Instructions |
# MAGIC |--|--|
# MAGIC | Task name | Enter **Query-Results** |
# MAGIC | Type | Choose **Notebook** |
# MAGIC | Source | Choose **Workspace** |
# MAGIC | Path | Use the navigator to specify the **Query Notebook Path** provided above (the `DE 5.2.4L - Query Results Job` notebook) |
# MAGIC | Compute | Keep **Serverless** |
# MAGIC | Depends on | Choose **DLT**, which is the previous task we defined |
# MAGIC
# MAGIC <br>
# MAGIC
# MAGIC 4. Click the blue **Create task** button
# MAGIC 5. Click the blue **Run now** button in the top right to run this job.
# MAGIC     - From the **Runs** tab, you will be able to click on the start time for this run under the **Active runs** section and visually track task progress.
# MAGIC     - Once all your tasks have succeeded, review the contents of each task to confirm expected behavior.
# MAGIC     - If a task fails, fix the problem and use **Repair run** on the failed run (see [Troubleshoot and repair job failures](https://docs.databricks.com/aws/en/jobs/repair-job-failures)).
# MAGIC 6. Land more data: run `DA.data_factory.load()` again in the cell above, then click **Run now** again. The new file is picked up incrementally by the pipeline.
# MAGIC
# MAGIC Run the cell below to print the expected configuration of the whole job and compare it with your job.

# COMMAND ----------

DA.print_job_config()

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC Once the job has succeeded, run the cell below. It only inspects the tables that the pipeline wrote to `workspace.dea_course` for the files landed so far; it does not check the settings of the job or of the pipeline.

# COMMAND ----------

DA.validate_job_results()

# COMMAND ----------

# ANSWER

# Reference solution: the settings of the finished job in the format of the Jobs API / the JSON view of the job.
# The pipeline task refers to the pipeline by id; use the id of your pipeline (see the pipeline settings).
DA.job_settings_json()

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC ## Clean up
# MAGIC
# MAGIC Delete the job and the pipeline (**Jobs & Pipelines** > the **⋮** menu of the job / pipeline > **Delete**). Deleting the pipeline also removes the tables that it owns. Then run `DA.cleanup()` in a cell to remove the lesson schema and the landed files.

# COMMAND ----------

# MAGIC %md-sandbox
# MAGIC &copy; 2023 Databricks, Inc. All rights reserved.<br/>
# MAGIC Apache, Apache Spark, Spark and the Spark logo are trademarks of the <a href="https://www.apache.org/">Apache Software Foundation</a>.<br/>
# MAGIC <br/>
# MAGIC <a href="https://databricks.com/privacy-policy">Privacy Policy</a> | <a href="https://databricks.com/terms-of-use">Terms of Use</a> | <a href="https://help.databricks.com/">Support</a>
