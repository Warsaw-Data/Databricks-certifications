# Databricks notebook source
# Shared setup for the serverless / Databricks Free Edition version of the course.
# Replaces the Academy `dbacademy` helper: no GitHub install, no DBFS, no REST calls, no cluster checks.
#
# Fixed locations (Unity Catalog):
#   catalog                                 workspace
#   lesson schema (tables, views, UDFs)     workspace.dea_course
#   lesson working files (Volume)           /Volumes/workspace/dea_course/working
#   generated course datasets (Volume)      /Volumes/workspace/dea_datasets/course
#
# Notebooks use these literal paths in SQL, so the catalog name is fixed to `workspace`
# (the default catalog in Databricks Free Edition).

import os
import re


class _Paths:
    def __repr__(self):
        return "\n".join(f"{k}: {v}" for k, v in sorted(vars(self).items()))


class _ServerlessHelper:
    catalog_name = "workspace"
    schema_name = "dea_course"
    datasets_schema_name = "dea_datasets"
    datasets_volume_name = "course"
    working_volume_name = "working"
    course_name = "data-engineer-serverless"

    def __init__(self):
        self.paths = _Paths()
        self.paths.datasets = f"/Volumes/{self.catalog_name}/{self.datasets_schema_name}/{self.datasets_volume_name}"
        self.paths.working_dir = f"/Volumes/{self.catalog_name}/{self.schema_name}/{self.working_volume_name}"
        self.username = spark.sql("SELECT current_user()").first()[0]
        self._datasets = []

    # --- naming helpers kept for compatibility with the original lessons -----------------------
    def unique_name(self, sep="_"):
        name = re.sub(r"[^a-zA-Z0-9]", sep, self.username.split("@")[0]).lower()
        return f"{name}{sep}{self.course_name.replace('-', sep)}"

    def to_schema_name(self, username=None, lesson_name=None):
        return self.schema_name

    # --- environment ----------------------------------------------------------------------------
    def _check_environment(self):
        runtime = os.environ.get("DATABRICKS_RUNTIME_VERSION", "")
        if not runtime.startswith("client."):
            print("WARNING: this notebook version targets serverless compute; the attached compute does not look like serverless "
                  f"(DATABRICKS_RUNTIME_VERSION='{runtime}'). It may still work, but it is untested.")
        catalogs = [r[0] for r in spark.sql("SHOW CATALOGS").collect()]
        assert self.catalog_name in catalogs, (
            f"Catalog '{self.catalog_name}' was not found (available: {catalogs}). Databricks Free Edition provides it by default. "
            f"On another workspace, create it or replace '{self.catalog_name}' in the setup and in the notebook paths.")

    def _create_schemas(self):
        c = self.catalog_name
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS {c}.{self.datasets_schema_name}")
        spark.sql(f"CREATE VOLUME IF NOT EXISTS {c}.{self.datasets_schema_name}.{self.datasets_volume_name}")
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS {c}.{self.schema_name}")
        spark.sql(f"CREATE VOLUME IF NOT EXISTS {c}.{self.schema_name}.{self.working_volume_name}")

    # --- lesson lifecycle -----------------------------------------------------------------------
    def reset_lesson(self):
        """Drops every table, view, function and working file of the lesson schema. Generated datasets are kept."""
        self._check_environment()
        spark.sql(f"DROP SCHEMA IF EXISTS {self.catalog_name}.{self.schema_name} CASCADE")

    def cleanup(self):
        spark.sql(f"DROP SCHEMA IF EXISTS {self.catalog_name}.{self.schema_name} CASCADE")
        print(f"Dropped schema {self.catalog_name}.{self.schema_name} (generated datasets were kept).")

    def init(self, datasets=()):
        """Creates the schemas and Volumes, generates the requested synthetic datasets, and selects the lesson schema."""
        self._check_environment()
        self._create_schemas()
        self.require_datasets(*datasets)
        spark.sql(f"USE CATALOG {self.catalog_name}")
        spark.sql(f"USE SCHEMA {self.schema_name}")

    def require_datasets(self, *names):
        for name in names:
            if name not in self._datasets:
                generate_dataset(self, name)  # defined in _synthetic_data
                self._datasets.append(name)

    def conclude_setup(self):
        print("\nSetup complete")
        print(f"Catalog / schema:  {self.catalog_name}.{self.schema_name}")
        print(f"Datasets path:     {self.paths.datasets}")
        print(f"Working directory: {self.paths.working_dir}")

    def clone_source_table(self, table_name, source_path, source_name=None):
        """Creates a lesson table from a generated Delta dataset (a deep copy; serverless cannot SHALLOW CLONE from a path)."""
        source_name = table_name if source_name is None else source_name
        print(f"Creating the \"{table_name}\" table from \"{source_path}/{source_name}\".", end="...")
        spark.sql(f"CREATE OR REPLACE TABLE {table_name} AS SELECT * FROM delta.`{source_path}/{source_name}`")
        print("done")


# COMMAND ----------

# MAGIC %run ./_synthetic_data

# COMMAND ----------

DA = _ServerlessHelper()
