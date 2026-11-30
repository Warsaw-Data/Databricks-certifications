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
# MAGIC # Orchestrating Jobs with Lakeflow Jobs (formerly Databricks Workflows)
# MAGIC
# MAGIC New updates to the Databricks Jobs UI have added the ability to schedule multiple tasks as part of a job, allowing Databricks Jobs to fully handle orchestration for most production workloads.
# MAGIC
# MAGIC Here, we'll start by reviewing the steps for scheduling a notebook task as a triggered standalone job, and then add a dependent task using a Lakeflow Spark Declarative Pipelines (formerly Delta Live Tables, DLT) pipeline. 
# MAGIC
# MAGIC ## Learning Objectives
# MAGIC By the end of this lesson, you should be able to:
# MAGIC * Schedule a notebook task in a Lakeflow Job
# MAGIC * Describe job scheduling options and the compute used by jobs
# MAGIC * Review Job Runs to track progress and see results
# MAGIC * Schedule a pipeline task in a Lakeflow Job
# MAGIC * Configure linear dependencies between tasks using the Jobs UI

# COMMAND ----------

# MAGIC %md
# MAGIC > **Serverless version:** jobs run on **serverless compute**, so there is no cluster, job cluster, cluster policy or pool to select. In Databricks Free Edition at most **5 job tasks** run at the same time and only **one pipeline** of a type can be active. The job and the pipeline are **created by hand in the UI**: the cells below print the values to enter, and the dataset behind the pipeline is synthetic.
# MAGIC
# MAGIC > **⚠️ This section may be outdated.** Databricks Workflows is now Lakeflow Jobs, the **Workflows** entry of the sidebar is now **Jobs & Pipelines**, and the UI of jobs changes frequently. See the current documentation: [Lakeflow Jobs](https://docs.databricks.com/aws/en/jobs/).

# COMMAND ----------

# MAGIC %run ../Includes/Classroom-Setup-05.1.1 

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC ## Generate Job Configuration
# MAGIC
# MAGIC Configuring this job will require parameters unique to a given user.
# MAGIC
# MAGIC Run the cell below to print out values you'll use to configure your job in subsequent steps.
# MAGIC
# MAGIC If the notebook path shows `<folder of this notebook>`, the folder could not be detected: select the notebook in the same folder as this one with the notebook navigator.

# COMMAND ----------

DA.print_job_config_v1()

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC ## Configure Job with a Single Notebook Task
# MAGIC
# MAGIC When using the Jobs UI to orchestrate a workload with multiple tasks, you'll always begin by creating a job with a single task.
# MAGIC
# MAGIC > **⚠️ This section may be outdated.** Jobs run on serverless compute and the Jobs UI has changed (**Jobs & Pipelines**, **Create** > **Job**, no cluster selection). See the current documentation: [Notebook task for jobs](https://docs.databricks.com/aws/en/jobs/tasks/notebook).
# MAGIC
# MAGIC Steps:
# MAGIC 1. Click **Jobs & Pipelines** in the sidebar, then click **Create** and choose **Job**.
# MAGIC 2. Configure the job and task as specified below. You'll need the values provided in the cell output above for this step.
# MAGIC
# MAGIC | Setting | Instructions |
# MAGIC |--|--|
# MAGIC | Task name | Enter **Reset** |
# MAGIC | Type | Choose **Notebook** |
# MAGIC | Source | Choose **Workspace** |
# MAGIC | Path | Use the navigator to specify the **Reset Notebook Path** provided above (the `DE 5.1.2 - Reset` notebook) |
# MAGIC | Compute | Keep **Serverless** (the only option in Databricks Free Edition) |
# MAGIC | Job name | In the top-left of the screen, replace the default job name with the **Job Name** provided above (the name of the job, not of the task) |
# MAGIC
# MAGIC <br>
# MAGIC
# MAGIC 3. Click the **Create task** button.
# MAGIC 4. Click the blue **Run now** button in the top right to start the job.
# MAGIC
# MAGIC <img src="https://files.training.databricks.com/images/icon_note_24.png"> **Note**: In the original course the task ran on an all-purpose cluster, which is billed at a higher rate than job compute. On serverless compute there is no such choice: the job gets serverless compute that starts and stops automatically for each run.
# MAGIC
# MAGIC When the run has finished, its **Status** is **Succeeded**. The `Reset` notebook prints that it removed the files landed by earlier runs; you will see the output in the next step.

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC
# MAGIC ## Explore Scheduling Options
# MAGIC
# MAGIC > **⚠️ This section may be outdated.** The trigger options of the Jobs UI have been extended (for example file arrival and table update triggers). See the current documentation: [Run jobs on a schedule](https://docs.databricks.com/aws/en/jobs/scheduled).
# MAGIC
# MAGIC Steps:
# MAGIC 1. On the right hand side of the Jobs UI, locate the **Job details** section.
# MAGIC 1. Under the **Schedules & Triggers** section, select the **Add trigger** button to explore scheduling options.
# MAGIC 1. Changing the **Trigger type** from **None (Manual)** to **Scheduled** will bring up a cron scheduling UI.
# MAGIC    - This UI provides extensive options for setting up chronological scheduling of your Jobs. A **Simple** schedule runs the job every N minutes, hours, days, ...; an **Advanced** schedule lets you choose the period, time and time zone. Settings configured with the UI can also be output in cron syntax (**Show Cron Syntax**), which can be edited if custom configuration not available with the UI is needed.
# MAGIC 1. At this time, we'll leave our job set to **Manual** scheduling; select **Cancel** to return to Job details.
# MAGIC
# MAGIC <img src="https://files.training.databricks.com/images/icon_note_24.png"> **Note**: Do not save a schedule in Databricks Free Edition for this exercise: every scheduled run consumes the daily compute quota.

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC
# MAGIC ## Review Run
# MAGIC
# MAGIC To review the job run:
# MAGIC 1. On the Jobs details page, select the **Runs** tab in the top-left of the screen (you should currently be on the **Tasks** tab)
# MAGIC 1. Find your job.
# MAGIC     - If **the job is still running**, it will be under the **Active runs** section. 
# MAGIC     - If **the job finished running**, it will be under the **Completed runs** section
# MAGIC 1. Open the output details by clicking on the timestamp field under the **Start time** column
# MAGIC     - If **the job is still running**, you will see the active state of the notebook with a **Status** of **`Pending`** or **`Running`** in the right side panel. 
# MAGIC     - If **the job has completed**, you will see the full execution of the notebook with a **Status** of **`Succeeded`** or **`Failed`** in the right side panel
# MAGIC   
# MAGIC The notebook employs the magic command **`%run`** to call an additional notebook using a relative path. Note that while not covered in this course, <a href="https://docs.databricks.com/aws/en/files/workspace-modules" target="_blank">Databricks supports loading Python modules from workspace files and Git folders (formerly Repos) using relative paths</a>.
# MAGIC
# MAGIC The actual outcome of the scheduled notebook is to reset the environment for our new job and pipeline: it makes sure that the lesson schema and working Volume exist and removes the files landed by earlier runs. In this serverless version it does not drop the lesson schema, because once the pipeline has run the schema contains tables that are owned by the pipeline.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Generate Pipeline
# MAGIC
# MAGIC > **⚠️ This section may be outdated.** Delta Live Tables is now Lakeflow Spark Declarative Pipelines; pipelines are created as **ETL pipelines** from **Jobs & Pipelines** and run on serverless compute with Unity Catalog. See the current documentation: [Configure pipelines](https://docs.databricks.com/aws/en/ldp/configure-pipeline).
# MAGIC
# MAGIC In this step, we'll add a pipeline to execute after the success of the task we configured at the start of this lesson.
# MAGIC
# MAGIC To focus on jobs and not pipelines, the pipeline code is provided in the notebook `DE 5.1.3 - DLT Job`. In the original course a utility command created the pipeline for us; here you create it by hand with the settings printed below.
# MAGIC
# MAGIC Run the cell below to print the pipeline settings.

# COMMAND ----------

DA.print_pipeline_config()

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC Steps:
# MAGIC 1. Click **Jobs & Pipelines** in the sidebar, then click **Create** and choose **ETL pipeline**.
# MAGIC 1. Enter the **Pipeline name**, and set the **Default catalog** (`workspace`) and **Default schema** (`dea_course`) printed above.
# MAGIC 1. Choose **Add existing assets**. As the **Pipeline root folder** select the folder that contains the notebook `DE 5.1.3 - DLT Job`, and as **Source code paths** select that notebook. Click **Add**.
# MAGIC 1. Open the **Settings** of the pipeline and, under **Configuration**, add the key `source` with the value printed above (the root folder of the course datasets). Click **Save**.
# MAGIC     - Alternatively, open the **JSON** view of the settings and paste the JSON printed above.
# MAGIC 1. Check that **Compute** is **Serverless** and that the pipeline is not **Continuous** (triggered mode).
# MAGIC
# MAGIC You do not have to run the pipeline yourself: the job will run it.
# MAGIC
# MAGIC <img src="https://files.training.databricks.com/images/icon_note_24.png"> **Note**: The notebook `DE 5.1.3 - DLT Job` reads the files of `retail-org` from the datasets root with **Auto Loader** (`cloud_files`) and publishes the tables to `workspace.dea_course`.

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC ## Configure a Pipeline Task
# MAGIC
# MAGIC > **⚠️ This section may be outdated.** The task type that was called **Delta Live Tables pipeline** is now **Pipeline**. See the current documentation: [Pipeline task for jobs](https://docs.databricks.com/aws/en/jobs/tasks/pipeline).
# MAGIC
# MAGIC Next, we need to add the task to run this pipeline.
# MAGIC
# MAGIC Steps:
# MAGIC 1. Open the job again (**Jobs & Pipelines** > your job) and click the **Tasks** tab.
# MAGIC 1. Click **Add task** (the **+** at the bottom of the task graph) and choose **Pipeline**.
# MAGIC 1. Configure the task as specified below.
# MAGIC
# MAGIC | Setting | Instructions |
# MAGIC |--|--|
# MAGIC | Task name | Enter **DLT** |
# MAGIC | Type | Choose **Pipeline** |
# MAGIC | Pipeline | Choose the pipeline configured above |
# MAGIC | Depends on | Choose **Reset**, which is the previous task we defined |
# MAGIC
# MAGIC <br>
# MAGIC
# MAGIC 4. Click the blue **Create task** button
# MAGIC     - You should now see a screen with 2 boxes and a downward arrow between them. 
# MAGIC     - Your **`Reset`** task will be at the top, leading into your **`DLT`** task. 
# MAGIC     - This visualization represents the dependencies between these tasks.
# MAGIC 5. Run the cell below to print the expected configuration of the whole job and compare it with your job.
# MAGIC     - If something differs, fix the task and click **Save task**.

# COMMAND ----------

DA.print_job_config_v2()

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC ## Run the job
# MAGIC Once the job has been properly configured, click the blue **Run now** button in the top right to start the job.
# MAGIC
# MAGIC **NOTE**: You may need to wait a few minutes as infrastructure for your job and pipeline is deployed. Free Edition allows only one active pipeline per pipeline type: if the run waits or fails because another update is active, wait until it finishes or stop it, and run the job again.

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC
# MAGIC ## Review Multi-Task Run Results
# MAGIC
# MAGIC To review run results:
# MAGIC 1. On the Job details page, select the **Runs** tab again and then the most recent run under **Active runs** or **Completed runs** depending on if the job has completed or not.
# MAGIC     - The visualizations for tasks will update in real time to reflect which tasks are actively running, and will change colors if task failures occur. 
# MAGIC 1. Clicking on a task box will render the scheduled notebook in the UI. 
# MAGIC     - You can think of this as just an additional layer of orchestration on top of the previous Databricks Jobs UI, if that helps;
# MAGIC     - Note that if you have workloads scheduling jobs with the CLI or REST API, <a href="https://docs.databricks.com/api/workspace/jobs/create" target="_blank">the JSON structure used to configure and get results about jobs has seen similar updates to the UI</a>.
# MAGIC
# MAGIC **NOTE**: At this time, pipelines scheduled as tasks do not directly render results in the Runs GUI; instead, you will be directed back to the pipeline GUI for the scheduled pipeline.
# MAGIC
# MAGIC When the job has succeeded, run the cell below. It only inspects the tables that the pipeline wrote to `workspace.dea_course`; it does not check the settings of the job.

# COMMAND ----------

DA.validate_job_v2_run()

# COMMAND ----------

# ANSWER

# Reference solution: the settings of the finished job in the format of the Jobs API / the JSON view of the job.
# The pipeline task refers to the pipeline by id; use the id of your pipeline (see the pipeline settings).
DA.job_settings_json_v2()

# COMMAND ----------

# ANSWER

# Reference solution: the settings of the first version of the job (only the Reset task).
DA.job_settings_json_v1()

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC ## Repair a Failed Run (optional)
# MAGIC
# MAGIC If a task of a run fails (for example because another pipeline update was active), you do not have to start over:
# MAGIC 1. Open the failed run from the **Runs** tab.
# MAGIC 1. Click **Repair run**, review the failed task and the tasks that depend on it, and confirm.
# MAGIC     - Only the failed tasks and their dependent tasks run again; the tasks that succeeded are not repeated.
# MAGIC
# MAGIC See [Troubleshoot and repair job failures](https://docs.databricks.com/aws/en/jobs/repair-job-failures).
# MAGIC
# MAGIC ## Clean up
# MAGIC
# MAGIC Before you start the next lab, delete the job and the pipeline of this lesson (**Jobs & Pipelines** > the **⋮** menu of the job / pipeline > **Delete**). Deleting the pipeline also removes the tables that it owns.

# COMMAND ----------

# MAGIC %md-sandbox
# MAGIC &copy; 2023 Databricks, Inc. All rights reserved.<br/>
# MAGIC Apache, Apache Spark, Spark and the Spark logo are trademarks of the <a href="https://www.apache.org/">Apache Software Foundation</a>.<br/>
# MAGIC <br/>
# MAGIC <a href="https://databricks.com/privacy-policy">Privacy Policy</a> | <a href="https://databricks.com/terms-of-use">Terms of Use</a> | <a href="https://help.databricks.com/">Support</a>
