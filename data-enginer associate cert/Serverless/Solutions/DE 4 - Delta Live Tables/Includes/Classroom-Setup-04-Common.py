# Databricks notebook source
# MAGIC %run ../../../Includes/_serverless_common

# COMMAND ----------

# The DataFactory is just a pattern to demonstrate a fake stream is more of a function
# streaming workloads than it is of a pipeline - this pipeline happens to stream data.
class DataFactory:
    topics = ["customers", "orders", "status"]

    def __init__(self):

        # Bind the stream-source to DA because we will use it again later.
        DA.paths.stream_source = f"{DA.paths.working_dir}/stream-source"

        self.source_dir = f"{DA.paths.datasets}/retail-pipeline"
        self.target_dir = DA.paths.stream_source

        # All three datasets *should* have the same count, but just in case,
        # We are going to take the smaller count of the three datasets
        self.max_batch = min(len(dbutils.fs.ls(f"{self.source_dir}/{topic}/stream_json")) for topic in self.topics)

        # Resume where the previous run stopped, so that running a setup notebook again does not restart the stream
        self.current_batch = self.landed_batches()

    def landed_batches(self):
        "Number of batches that were already copied into the stream source (the smallest count of the three topics)"
        counts = []
        for topic in self.topics:
            try:
                counts.append(len(dbutils.fs.ls(f"{self.target_dir}/{topic}")))
            except Exception:
                counts.append(0)  # the directory does not exist yet
        return min(counts)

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

class PipelineConfig():
    def __init__(self, pipeline_name, source, notebooks, catalog="workspace", schema="dea_course", mode="Triggered"):
        self.pipeline_name = pipeline_name # The name of the pipeline
        self.source = source               # Custom Property
        self.notebooks = notebooks         # This list of notebooks for this pipeline
        self.catalog = catalog             # Default catalog of the pipeline
        self.schema = schema               # Default (target) schema of the pipeline
        self.mode = mode                   # Pipeline mode

    def __repr__(self):
        content  = f"Name:      {self.pipeline_name}\n"
        content += f"Catalog:   {self.catalog}\nSchema:    {self.schema}\nMode:      {self.mode}\n"
        content += f"Source:    {self.source}\n"
        content += f"Notebooks: {self.notebooks[0]}"
        for notebook in self.notebooks[1:]: content += f"\n           {notebook}"
        return content

# COMMAND ----------

def get_pipeline_config(language):
    """
    Returns the configuration to be used by the student in configuring the pipeline.
    """
    import os

    assert language in ["SQL", "Python"], f"A valid language must be specified, found {language}"

    # The working directory of a serverless notebook is usually the workspace folder that contains it, but this is not guaranteed
    base_path = os.getcwd()
    if base_path.startswith("/Workspace/"): base_path = base_path[len("/Workspace"):]
    else: base_path = "<workspace folder of this notebook>"

    pipeline_name = f"{DA.unique_name(sep='-')}: Example Pipeline"

    AB = "A" if language == "SQL" else "B"
    return PipelineConfig(pipeline_name, DA.paths.stream_source, [
        f"{base_path}/DE 4.1{AB} - {language} Pipelines/DE 4.1.1 - Orders Pipeline",
        f"{base_path}/DE 4.1{AB} - {language} Pipelines/DE 4.1.2 - Customers Pipeline",
        f"{base_path}/DE 4.1{AB} - {language} Pipelines/DE 4.1.3 - Status Pipeline"
    ], catalog=DA.catalog_name, schema=DA.schema_name)

DA.get_pipeline_config = get_pipeline_config

# COMMAND ----------

def print_pipeline_config(language):
    "Renders the settings to type into the pipeline UI as HTML"

    config = get_pipeline_config(language)

    width = "100%"

    def row(label, value):
        return f"""
    <tr>
        <td style="white-space:nowrap; width:1em">{label}</td>
        <td><input type="text" value="{value}" style="width: {width}"></td></tr>"""

    html = """<table style="width:100%">"""
    html += row("Pipeline Name:", config.pipeline_name)
    html += row("Default Catalog:", config.catalog)
    html += row("Default / Target Schema:", config.schema)
    html += row("Compute:", "Serverless")
    html += row("Pipeline Mode:", config.mode)
    html += row("Configuration Key:", "source")
    html += row("Configuration Value:", config.source)

    for i, path in enumerate(config.notebooks):
        html += row(f"Notebook #{i+1} Path:", path)

    html += "</table>"

    displayHTML(html)

DA.print_pipeline_config = print_pipeline_config

# COMMAND ----------

def validate_pipeline_output(*groups):
    "Checks that the tables published by the pipeline exist after a successful update (groups: orders, customers, status)"

    expected = {
        "orders":    ["orders_bronze", "orders_silver", "orders_by_date"],
        "customers": ["customers_bronze", "customers_bronze_clean", "customers_silver", "customer_counts_state"],
        "status":    ["status_bronze", "status_silver", "email_updates"]
    }
    groups = groups or ("orders",)
    missing = []

    for group in groups:
        assert group in expected, f"Unknown group \"{group}\", expected one of {list(expected)}"

        try:
            landed = spark.read.text(f"{DA.paths.stream_source}/{group}").count()
        except Exception:
            landed = 0  # nothing was landed yet
        print(f"Source files landed so far contain {landed} {group} rows; the {group}_bronze table should hold the same number after an update that has finished.")

        for table in expected[group]:
            full_name = f"{DA.catalog_name}.{DA.schema_name}.{table}"
            if spark.catalog.tableExists(full_name):
                print(f"  found    {full_name}: {spark.table(full_name).count()} rows")
            else:
                print(f"  MISSING  {full_name}")
                missing.append(full_name)

    assert not missing, f"{len(missing)} table(s) not found. Double check the pipeline settings (default catalog and schema, notebook libraries) and that the update completed."
    print("\nAll expected tables exist.")

DA.validate_pipeline_output = validate_pipeline_output
