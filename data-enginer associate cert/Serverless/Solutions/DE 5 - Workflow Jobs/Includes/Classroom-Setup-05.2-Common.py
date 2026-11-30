# Databricks notebook source
# MAGIC %run ../../../Includes/_serverless_common

# COMMAND ----------

# MAGIC %run ../../../Includes/_multi-task-jobs-config

# COMMAND ----------

# Jobs and pipelines are created by hand in the Jobs & Pipelines UI. These functions only compute and print the values to enter.

def get_pipeline_config():
    pipeline_name = f"{DA.unique_name(sep='-')}: Pipeline Lab w/Job"
    notebook = lesson_notebook_path("DE 5.2.3L - DLT Job")
    return PipelineConfig(pipeline_name, notebook, configuration={
        "datasets_path": DA.paths.datasets,
        "source": DA.paths.stream_path,
    })


def get_job_config():
    job_name = f"{DA.unique_name(sep='-')}: Jobs Lab"
    pipeline_config = get_pipeline_config()
    return JobConfig(job_name, [
        TaskConfig(name="Batch-Job", resource_type="Notebook",
                   resource=lesson_notebook_path("DE 5.2.2L - Batch Job")),
        TaskConfig(name="DLT", resource_type="Pipeline", resource=pipeline_config.pipeline_name,
                   depends_on=["Batch-Job"]),
        TaskConfig(name="Query-Results", resource_type="Notebook",
                   resource=lesson_notebook_path("DE 5.2.4L - Query Results Job"), depends_on=["DLT"]),
    ])


DA.get_pipeline_config = get_pipeline_config
DA.get_job_config = get_job_config
DA.print_pipeline_config = lambda: print_pipeline_config(get_pipeline_config())
DA.print_job_config = lambda: print_job_config(get_job_config())
DA.job_settings_json = lambda: print(job_settings_json(get_job_config()))

# COMMAND ----------

def validate_job_results():
    """Light check of the results of the job: inspects the tables written by the pipeline for the files landed so far."""
    landed = [f for f in dbutils.fs.ls(DA.paths.stream_path) if f.name.endswith(".json")]
    assert len(landed) > 0, f"No files were landed in {DA.paths.stream_path}. Did the Batch-Job task run?"

    recordings = spark.read.json(DA.paths.stream_path)
    patients = spark.read.option("header", "true").csv(f"{DA.paths.datasets}/healthcare/patient")

    validate_tables([
        ("recordings_bronze", recordings.count()),
        ("pii", patients.count()),
        ("recordings_enriched", recordings.where("heartrate > 0").count()),  # every mrn exists in the patient file
        ("daily_patient_avg", None),
    ])


DA.validate_job_results = validate_job_results

# COMMAND ----------

class DataFactory:
    def __init__(self, stream_path):
        self.stream_path = stream_path
        self.source = f"{DA.paths.datasets}/healthcare/tracker/streaming"
        self.max_file = len([f for f in dbutils.fs.ls(self.source) if f.name.endswith(".json")])
        try:
            self.curr_mo = 1 + int(max([f.name.split(".")[0] for f in dbutils.fs.ls(self.stream_path)]))
        except Exception:
            self.curr_mo = 1  # the landing directory does not exist yet or is empty

    def _copy_next_file(self):
        curr_file = f"{self.curr_mo:02}.json"
        target_file = f"{self.stream_path}/{curr_file}"
        print(f"Loading the file {curr_file} to the {target_file}")
        dbutils.fs.mkdirs(self.stream_path)
        dbutils.fs.cp(f"{self.source}/{curr_file}", target_file)
        self.curr_mo += 1

    def load(self, continuous=False):
        if self.curr_mo > self.max_file:
            print("Data source exhausted\n")
        elif continuous == True:
            while self.curr_mo <= self.max_file:
                self._copy_next_file()
        else:
            self._copy_next_file()
