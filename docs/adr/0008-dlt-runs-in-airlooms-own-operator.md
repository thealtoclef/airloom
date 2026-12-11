# dlt runs in airloom's own operator, not in dlt's Airflow helper

Cosmos is the dbt project's own way of running on Airflow, and `kind: dbt` builds on it. dlt's equivalent is
`dlt.helpers.airflow_helper.PipelineTasksGroup`. It does two things:

- **Builds tasks.** It takes pipeline and source objects created at parse time and adds one `PythonOperator` per
  run, or per connected component with `decompose`. Constructing it sets `DLT_PROJECT_DIR`, `DLT_DATA_DIR` and
  `DLT_LOCAL_DIR` in `os.environ` and reloads dlt's config providers, so that `.dlt/config.toml` under the DAGs
  folder is read.
- **Runs a pipeline in a task** (`PipelineTasksGroup._run`), with these practices: a fresh, uniquely named local
  data directory per run, wiped afterwards, so state and schema are restored from the destination; the dlt logger
  redirected to the task log; progress logged every 30 seconds; run-scoped config through `dlt.config.values`
  rather than process-wide settings: `data_writer.buffer_max_items` 1000, `load.raise_on_failed_jobs` true, and
  `destination.truncate_tables_on_staging_destination_before_load` false when tasks of one source run in parallel;
  and an optional tenacity retry of the load step.

## Considered Options

- **Build DAGs with `PipelineTasksGroup`.** Rejected. It writes environment variables and needs pipeline objects
  at parse time, which breaks pure builds; its tasks are `PythonOperator` closures with no outlets, which a native
  YAML Dag cannot use; and it splits by connected components, not tables.
- **Call `PipelineTasksGroup._run` from `execute()`.** Rejected: a private method on a `TaskGroup` that has to be
  constructed outside a DAG.
- **Apply the helper's run practices in `DltResourceOperator.execute()` with dlt's public APIs.** Chosen.

Extract, normalize and load stay in one task. Splitting them across tasks would need the pipeline's working
directory on a volume shared between workers; the helper supports that only through a Composer GCS mount, which its
own documentation calls slow and non-atomic. dlt commits incremental state together with a successful load, so a
failed try loses nothing and the retry extracts again.

## Decision

**dlt runs in `DltResourceOperator`, airloom's own operator. Its `execute()` keeps the helper's run practices:**

- the pipeline lives in a new temporary directory (`pipelines_dir`), removed when the task ends, success or
  failure;
- progress is logged to the task log every 30 seconds (`dlt.progress.log`);
- the run is wrapped in `dlt.config.values(...)` with `data_writer.buffer_max_items: 1000`,
  `load.raise_on_failed_jobs: true` and `destination.truncate_tables_on_staging_destination_before_load: false`,
  since every table of a source is its own task and they run in parallel;
- dlt logs reach the task log through stdout, which the Airflow 3 supervisor captures; no logger is redirected.

Retries are Airflow task retries. The helper's in-task load retry is not used, so a retry is visible as an Airflow
try.

airloom does not read `.dlt/config.toml` from the DAGs folder: dlt configuration reaches a task only through the
spec.

## Consequences

- airloom owns the dlt operator: one table per task, outlets, pure builds and native YAML support, none of which the
  helper offers.
- A task never depends on files a previous task left on the worker.
- Settings apply to one run only, so tasks sharing a worker process cannot leak configuration into each other.
- When dlt changes its helper's practices, airloom follows deliberately, by changing the operator.
