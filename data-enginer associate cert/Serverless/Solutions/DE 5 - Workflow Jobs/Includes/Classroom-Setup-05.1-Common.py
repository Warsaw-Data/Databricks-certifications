# Databricks notebook source
# MAGIC %run ../../../Includes/_serverless_common

# COMMAND ----------

# MAGIC %run ../../../Includes/_multi-task-jobs-config

# COMMAND ----------

# The DataFactory is just a pattern to demonstrate a fake stream is more of a function
# streaming workloads than it is of a pipeline - this pipeline happens to stream data.
class DataFactory:
    def __init__(self):

        # Bind the stream-source to DA because we will use it again later.
        DA.paths.stream_source = f"{DA.paths.working_dir}/stream-source"

        self.source_dir = f"{DA.paths.datasets}/retail-pipeline"
        self.target_dir = DA.paths.stream_source

        # All three datasets *should* have the same count, but just in case,
        # We are going to take the smaller count of the three datasets
        orders_count = len(dbutils.fs.ls(f"{self.source_dir}/orders/stream_json"))
        status_count = len(dbutils.fs.ls(f"{self.source_dir}/status/stream_json"))
        customer_count = len(dbutils.fs.ls(f"{self.source_dir}/customers/stream_json"))
        self.max_batch = min(min(orders_count, status_count), customer_count)

        self.current_batch = 0

    def load(self, continuous=False, delay_seconds=5):
        import time
        self.start = int(time.time())

        if self.current_batch >= self.max_batch:
            print("Data source exhausted\n")
            return False
        elif continuous:
            while self.load():
                time.sleep(delay_seconds)
            return False
        else:
            print(f"Loading batch {self.current_batch+1} of {self.max_batch}", end="...")
            self.copy_file("customers")
            self.copy_file("orders")
            self.copy_file("status")
            self.current_batch += 1
            print(f"{int(time.time())-self.start} seconds")
            return True

    def copy_file(self, dataset_name):
        source_file = f"{self.source_dir}/{dataset_name}/stream_json/{self.current_batch:02}.json"
        target_file = f"{self.target_dir}/{dataset_name}/{self.current_batch:02}.json"
        dbutils.fs.mkdirs(f"{self.target_dir}/{dataset_name}")
        dbutils.fs.cp(source_file, target_file)

# COMMAND ----------

# Jobs and pipelines are created by hand in the Jobs & Pipelines UI. These functions only compute and print the values to enter.

def get_job_config_v1():
    """Job with the single notebook task `Reset`."""
    job_name = f"{DA.unique_name(sep='-')}: Example Job"
    reset_notebook = lesson_notebook_path("DE 5.1.2 - Reset")
    return JobConfig(job_name, [
        TaskConfig(name="Reset", resource_type="Notebook", resource=reset_notebook),
    ])


def get_pipeline_config():
    pipeline_name = f"{DA.unique_name(sep='-')}: Pipeline Demo w/Job"
    notebook = lesson_notebook_path("DE 5.1.3 - DLT Job")
    return PipelineConfig(pipeline_name, notebook, configuration={"source": DA.paths.datasets})


def get_job_config_v2():
    """Job with the notebook task `Reset` followed by the pipeline task `DLT`."""
    job_config = get_job_config_v1()
    pipeline_config = get_pipeline_config()
    job_config.tasks.append(
        TaskConfig(name="DLT", resource_type="Pipeline", resource=pipeline_config.pipeline_name, depends_on=["Reset"]))
    return job_config


DA.get_job_config = get_job_config_v1
DA.get_job_config_v2 = get_job_config_v2
DA.get_pipeline_config = get_pipeline_config
DA.print_job_config_v1 = lambda: print_job_config(get_job_config_v1())
DA.print_job_config_v2 = lambda: print_job_config(get_job_config_v2())
DA.print_pipeline_config = lambda: print_pipeline_config(get_pipeline_config())
DA.job_settings_json_v1 = lambda: print(job_settings_json(get_job_config_v1()))
DA.job_settings_json_v2 = lambda: print(job_settings_json(get_job_config_v2()))

# COMMAND ----------

def validate_job_v2_run():
    """Light check of the results of the job (Reset + DLT): inspects the tables written by the pipeline."""
    source = f"{DA.paths.datasets}/retail-org"
    orders = spark.read.json(f"{source}/sales_orders")
    expected_raw = orders.count()
    expected_cleaned = orders.where("order_number IS NOT NULL").count()  # the valid_order_number expectation drops the others
    expected_customers = spark.read.option("header", "true").csv(f"{source}/customers").count()

    validate_tables([
        ("sales_orders_raw", expected_raw),
        ("customers", expected_customers),
        ("sales_orders_cleaned", expected_cleaned),
        ("sales_order_in_la", None),
        ("sales_order_in_chicago", None),
    ])


DA.validate_job_v2_run = validate_job_v2_run
