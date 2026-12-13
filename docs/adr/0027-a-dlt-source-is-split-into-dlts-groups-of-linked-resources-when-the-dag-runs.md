# A dlt source is split into dlt's groups of linked resources when the DAG runs

Supersedes [0006](0006-a-dlt-dag-has-one-task-per-table.md), and the one table and one outlet of a task in
[0007](0007-a-dlt-task-owns-its-pipeline-schema-and-outlet.md).

A `kind: dlt` spec listed tables, and each table was one task: a pipeline that selected the source's resource of
that name. This took a table, a resource and a task to be one thing. In dlt they are not:

- **A transformer is extracted with its parents.** dlt evaluates every ancestor of a selected resource, so each
  task of a transformer repeated its parents' extraction. A REST API source is built this way: dlt's own
  `rest_api` source makes every endpoint that resolves a parameter from another endpoint a transformer of it
  (`data_from`). A source whose endpoints hang off one listing called that listing once per table, and a
  transformer of a transformer re-read both.
- **A resource writes any number of tables.** A CDC source reads a replication slot in one resource and routes each
  change to its table with `dlt.mark.with_table_name`. Its tables are not resources, so they could not be
  selected, and a slot has one reader, so its tables cannot be split across tasks.

dlt's Airflow helper (`PipelineTasksGroup.add_run`) runs a source as one task, or, with `decompose`, as one task per
group of linked resources: `source.decompose("scc")`, the connected components of the resource graph, so that each
resource or transformer is extracted once. Its first group runs before the others, "to safely create the initial
schema in the destination". Dagster's dlt integration runs a source in one step and materializes an asset per
resource. Neither runs a table on its own, and neither asks for the groups: both read them off the source.

The helper decomposes a source it is given called: it calls the source each time the DAG file is parsed. A
source's body is arbitrary code that resolves its secrets and may do I/O: a Postgres CDC source sets up its
publication and slot and reads the database's columns when called. airloom builds a DAG without calling it, like
Cosmos building from a pinned manifest rather than running `dbt ls`.

## Considered Options

- **Keep a task per table.** Rejected: it repeats extraction for every transformer and cannot express a resource
  that writes several tables.
- **Call the source while building, and decompose it as dlt's helper does.** Rejected: the build would need the
  source's secrets, run the source's I/O on every parse of the Dag processor and every worker, and change the DAG
  with the source's external state.
- **The spec lists each task's group of linked resources.** Rejected: the groups follow from the source's code, which
  a spec's writer should not have to read, and a wrong group surfaces only when the task runs anyway.
- **One task per source.** Rejected: one failing group stops every other group, and dlt's extract is
  all-or-nothing.
- **Split the source when the DAG runs, with dlt's own decomposition, into a task per group with Airflow's dynamic
  task mapping.** Chosen.

## Decision

**A `kind: dlt` spec lists the resources it loads. When the DAG runs, its first task calls the source, splits the
resources into groups with dlt's `decompose("scc")` and loads the first group; a task mapped over the other groups
loads each under its own pipeline. Each table a group writes is an asset event through an asset alias:**

```yaml
resources:
  repositories: {}
  commits: {}
  pull_requests: {hints: {primary_key: [id], write_disposition: merge}}
```

- `DltDecomposeOperator` (task `load_first`) loads the first group, creating the dataset and dlt's own tables once
  as dlt's helper does, and returns the others, each as the `pipeline_name` and `resource_group` of a
  `DltSourceOperator` (formerly `DltResourceOperator`), mapped as task `load` and labelled by its pipeline.
- A group's pipeline, and its schema, is named `<source>__<root>`, after the resource the group hangs off, so it
  keeps its state whether or not that resource is listed. dlt extracts an unlisted parent without loading it.
- The outlet of both tasks is an asset alias named after the dataset's URI. After its load a task emits an asset
  event through it for each table the run wrote, named by where the destination keeps the table. A resource routing
  items to tables needs no list of them.
- A relation read is one resource per relation, named by the spec (a dbt model by name, or a table of the
  dataset); `relation_source` reads them all, unlinked, so each is a group of its own. Every relation read is an
  inlet of both tasks.
- `bootstrap` is removed: the first group always runs first.

## Consequences

- A source is extracted once per group per run, as with dlt's helper; a source whose resources all hang off one
  parent is one task.
- A failure fails its group; the other groups load, and each retries on its own.
- The groups and the tables' assets are known when a run starts, not when the DAG is built: the graph shows
  `load_first` and the mapped `load`, and an asset exists from its first event. A DAG scheduled on a table's URI is
  triggered by the alias's events like any other.
- An asset event marks a table a run wrote rows to; a run that writes none to a table emits none for it.
- Pipelines are renamed from `<source>__<table>` to `<source>__<root>`; a root resource's pipeline keeps its name
  and state, its transformers' former pipelines are left unused.
