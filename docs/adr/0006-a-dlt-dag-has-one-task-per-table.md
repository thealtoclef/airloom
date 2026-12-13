# A dlt DAG has one task per table

Superseded by
[0027](0027-a-dlt-source-is-split-into-dlts-groups-of-linked-resources-when-the-dag-runs.md): a source is split into
dlt's groups of linked resources when the DAG runs, a task each, so a transformer is extracted once with its parents.

Cosmos renders a dbt project as one task per model, plus its tests. `kind: dlt` should be as direct: one task per
table, so a failure retries one table and each task's outlet is exactly one table.

The question was whether dlt can run a transformer without its parent. A probe on dlt 1.33 with
`parents → kids → grandkids` and DuckDB:

| `with_resources(...)` | evaluated | tables loaded |
|---|---|---|
| `kids` | `parents`, `kids` | `kids` |
| `grandkids` | `parents`, `kids`, `grandkids` | `grandkids` |

dlt evaluates every ancestor of a selected transformer and loads only the selected resource, so any resource can be
its own task.

## Considered Options

- **One task per source.** Rejected. dlt's extract step is all-or-nothing: an exception in one resource fails the
  whole extract and nothing is loaded, so one broken endpoint leaves every table of the source stale. dlt has no
  option to skip a failing resource; `load.raise_on_failed_jobs: false` isolates only failed load jobs, not
  extraction. The task would also retry everything and emit one asset event for all tables.
- **dlt's `decompose("scc")`.** Rejected: it splits into connected components, not tables, so a source whose
  resources all hang off one parent stays one task; and it decides the split at runtime from the resource graph.
- **Declared groups of tables per task.** Rejected: a second layout for the same thing, carrying a hand-tuned
  optimisation in the spec.

## Decision

**A `kind: dlt` spec lists its tables, the source's resources. Each table is one task, named after the table, with
one outlet.**

```yaml
tables:
  users: {}
  user_details: {}
  orders: {hints: {primary_key: [id]}}
```

- A table's asset is named by where its destination keeps it, as dlt's naming writes the table.
- Child tables that dlt creates from nested data belong to their resource's task and are not separate assets.
- `bootstrap: <table>` runs one table's task before all the others.
- The list is explicit: listing a source's resources means calling the source, which is not allowed during a build.

## Consequences

- The DAG mirrors Cosmos: one task and one asset per table.
- Each task re-reads the ancestors of its resource. In a source where several transformers hang off one listing,
  every one of their tasks repeats the listing. That cost in API calls and rate limit is accepted for the simpler
  model; a source where it is too expensive is changed in its own code.
- A parent's incremental state lives in each task's pipeline, so each task sees the parent items new to it.
