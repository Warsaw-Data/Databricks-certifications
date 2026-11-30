# Databricks notebook source
# Helpers for the DE 5 (Jobs) lessons of the serverless / Databricks Free Edition version of the course.
#
# The original course created the jobs and pipelines with the Databricks REST API (dbacademy client). Here the student creates
# them by hand in the Jobs & Pipelines UI, so this notebook only
#   * describes the configuration to enter (TaskConfig / JobConfig / PipelineConfig) and renders it as HTML,
#   * renders the same configuration as JSON (reference solution of the job, paste-able JSON of the pipeline),
#   * offers light validation helpers that only inspect the tables written by a run.
# Needs `DA` (run `_serverless_common` first). Normally this logic would live in a lesson specific setup file; it is kept in
# a separate notebook so that the pattern is easy to see.

# COMMAND ----------

import html as _html
import json as _json
import os as _os

# COMMAND ----------

class TaskConfig():
    """One task of a job. resource_type is "Notebook" or "Pipeline"; resource is a notebook path or a pipeline name."""
    def __init__(self, name, resource_type, resource, depends_on=None, params=None):
        self.name = name
        self.resource_type = resource_type
        self.resource = resource
        self.depends_on = list(depends_on or [])
        self.params = dict(params or {})


class JobConfig():
    def __init__(self, job_name, tasks):
        self.job_name = job_name
        self.tasks = tasks


class PipelineConfig():
    def __init__(self, pipeline_name, notebook, configuration=None):
        self.pipeline_name = pipeline_name
        self.notebook = notebook
        self.configuration = dict(configuration or {})

# COMMAND ----------

def lesson_notebook_path(notebook_name):
    """Workspace path of a notebook stored next to the notebook that is being run (best effort).

    Serverless notebooks use the folder of the notebook as the working directory. When that is not a workspace folder the
    path cannot be detected and a placeholder is returned; use the notebook navigator of the Jobs UI in that case."""
    folder = _os.getcwd()
    if folder.startswith("/Workspace/"):
        return f"{folder}/{notebook_name}"
    return f"<folder of this notebook>/{notebook_name}"


def reset_lesson_safely():
    """DA.reset_lesson() without failing the notebook: a schema that still contains tables owned by a pipeline may not be
    droppable. In that case delete the pipeline (this removes its tables) and run the notebook again."""
    try:
        DA.reset_lesson()
    except Exception as e:
        print("WARNING: the lesson schema could not be dropped (does a pipeline still own tables in it?). "
              "Delete the pipeline of this lesson in Jobs & Pipelines and run this cell again for a clean start.")
        print(f"  {str(e).strip().splitlines()[0]}")

# COMMAND ----------

_BORDER = "1px solid rgba(0, 0, 0, 0.25)"
_TD = f"white-space:nowrap; padding: 8px; border: 0; border-left: {_BORDER}; border-top: {_BORDER}"
_TH = f"{_TD}; background-color: rgba(245,245,245,1)"
_TABLE = (f"width:100%; border-collapse: separate; border-spacing: 0; border-right: {_BORDER}; "
          f"border-bottom: {_BORDER}; color: rgba(0, 0, 0, 0.8)")


def _e(value):
    return _html.escape(str(value), quote=True)


def _input(value):
    return f'<input type="text" value="{_e(value)}" style="width:100%; font-weight: bold">'


def print_job_config(job_config):
    """Renders the configuration of the job as HTML (the values to enter in the Jobs UI)."""
    rows = ""
    for i, task in enumerate(job_config.tasks):
        params = ", ".join(f"{k} = {v}" for k, v in task.params.items()) or "(none)"
        rows += f"""
            <tr>
                <td style="{_TD}">Task #{i + 1}:</td>
                <td style="{_TD}">{_input(task.name)}</td>
                <td style="{_TD}; font-weight: bold">{_e(task.resource_type)}</td>
                <td style="{_TD}">{_input(task.resource)}</td>
                <td style="{_TD}; font-weight: bold">Serverless</td>
                <td style="{_TD}; font-weight: bold">{_e(", ".join(task.depends_on)) or "(none)"}</td>
                <td style="{_TD}; font-weight: bold">{_e(params)}</td>
            </tr>"""

    displayHTML(f"""
    <p style="font-size: 16px; margin-bottom: 4px">Job name:</p>
    {_input(job_config.job_name)}
    <p></p>
    <table style="{_TABLE}">
        <tr>
            <td style="{_TH}; width:1em"></td>
            <td style="{_TH}; width:12em">Task name</td>
            <td style="{_TH}">Type</td>
            <td style="{_TH}">Notebook path / Pipeline</td>
            <td style="{_TH}">Compute</td>
            <td style="{_TH}">Depends on</td>
            <td style="{_TH}">Parameters</td>
        </tr>{rows}
    </table>""")


def pipeline_settings_json(pipeline_config):
    """Pipeline settings in the format of the **JSON** view of the pipeline settings (Settings > JSON)."""
    return _json.dumps({
        "name": pipeline_config.pipeline_name,
        "catalog": DA.catalog_name,
        "schema": DA.schema_name,
        "serverless": True,
        "continuous": False,
        "libraries": [{"notebook": {"path": pipeline_config.notebook}}],
        "configuration": pipeline_config.configuration,
    }, indent=2)


def print_pipeline_config(pipeline_config):
    """Renders the configuration of the pipeline as HTML (the values to enter in the pipeline UI)."""
    settings = [
        ("Pipeline name", pipeline_config.pipeline_name),
        ("Default catalog", DA.catalog_name),
        ("Default schema", DA.schema_name),
        ("Source code (notebook)", pipeline_config.notebook),
        ("Compute", "Serverless"),
        ("Pipeline mode", "Triggered (not continuous)"),
    ]
    settings += [(f"Configuration: {key}", value) for key, value in pipeline_config.configuration.items()]
    rows = "".join(f"""
            <tr>
                <td style="{_TD}; background-color: rgba(245,245,245,1); width:14em">{_e(label)}</td>
                <td style="{_TD}">{_input(value)}</td>
            </tr>""" for label, value in settings)

    displayHTML(f"""
    <table style="{_TABLE}">{rows}
    </table>
    <details style="margin-top: 8px">
        <summary>Pipeline settings as JSON (optional: paste into <b>Settings &gt; JSON</b> of the pipeline)</summary>
        <pre>{_e(pipeline_settings_json(pipeline_config))}</pre>
    </details>""")


def job_settings_json(job_config, pipeline_ids=None):
    """Reference solution: the job in the format of the Jobs API / the job's JSON view. A pipeline task refers to the
    pipeline by id, which is only known after the pipeline exists; pass {pipeline name: id} to fill it in."""
    pipeline_ids = pipeline_ids or {}
    tasks = []
    for task in job_config.tasks:
        definition = {"task_key": task.name}
        if task.resource_type == "Pipeline":
            definition["pipeline_task"] = {"pipeline_id": pipeline_ids.get(task.resource, "<id of the pipeline created above>")}
        else:
            definition["notebook_task"] = {"notebook_path": task.resource, "source": "WORKSPACE"}
            if task.params:
                definition["notebook_task"]["base_parameters"] = task.params
        if task.depends_on:
            definition["depends_on"] = [{"task_key": key} for key in task.depends_on]
        tasks.append(definition)
    return _json.dumps({"name": job_config.job_name, "max_concurrent_runs": 1, "tasks": tasks}, indent=2)

# COMMAND ----------

def validate_tables(checks):
    """Light validation of the results of a run. checks = [(table name in the lesson schema, expected row count or None)].
    None only requires at least one row. Only inspects Spark tables; the job and pipeline settings are not checked."""
    problems = []
    for table, expected in checks:
        full_name = f"{DA.catalog_name}.{DA.schema_name}.{table}"
        try:
            count = spark.table(full_name).count()
        except Exception:
            problems.append(f"The table {full_name} does not exist. Did the job (and its pipeline task) run successfully?")
            continue
        if expected is None and count == 0:
            problems.append(f"The table {full_name} is empty.")
        elif expected is not None and count != expected:
            problems.append(f"The table {full_name} has {count} rows, expected {expected}.")
        else:
            print(f"{full_name}: {count} rows")
    assert not problems, "\n" + "\n".join(problems)
    print("All tests passed!")
