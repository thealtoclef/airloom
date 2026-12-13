# A dlt task owns its pipeline, schema and outlet

Partially superseded by
[0027](0027-a-dlt-source-is-split-into-dlts-groups-of-linked-resources-when-the-dag-runs.md): a task loads a group of
linked resources under `<source>__<root>`, and emits an asset event per table it writes through an asset alias.

Every task of a `kind: dlt` spec loads the same source into the same dataset. dlt keys pipeline state by pipeline
name and schemas by schema name, and by default names the schema after the source.

A probe with two tasks of one source into one DuckDB dataset, then a third run of the first task from an empty
pipelines directory, as on a fresh worker:

- **Shared schema name:** the restored schema of the first task also contained the second task's table. dlt
  restored the newest version of the shared schema, written by the other task.
- **Schema named after the pipeline** (`source.clone(with_name=...)`): the restored schema contained only the
  task's own table.

With a shared schema, a refresh of one task would drop other tasks' tables. Separately, native Airflow YAML Dags
cannot declare `outlets` on a task.

## Considered Options

- **One pipeline per spec, shared by its tasks.** Rejected: tasks would contend for one state and could not run in
  parallel.
- **A pipeline per task with the source's schema name.** Rejected: the schema leaks between tasks, as the probe
  shows.
- **Outlets set by the `kind: dlt` builder.** Rejected: native YAML tasks would emit no assets.

## Decision

**`DltResourceOperator` loads one table under the pipeline `<source alias>__<table>`, with a schema of the same
name, and derives its outlet in its constructor.**

- `execute()` calls the source, selects the table with `with_resources`, clones the source with the schema named
  after the pipeline, and runs it.
- The outlet `<destination type>://<project>/<dataset>/<table>` is derived from the operator's arguments unless
  `outlets` is passed, so native YAML tasks emit the same asset as `kind: dlt` tasks.

## Consequences

- A task's state and schema are its own; changing or refreshing one task affects only its table.
- The dataset's `_dlt_version` holds one schema per task.
- Renaming a table or the source alias starts its task with new state and a new schema.
