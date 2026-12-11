# A dlt DAG has a `refresh` param

dlt can reset a pipeline as part of a run with `pipeline.run(..., refresh=...)`: `drop_sources` drops the
schema's tables and state, `drop_resources` drops the selected resources' tables and state, and `drop_data`
truncates the selected tables and resets their incremental state. An operator needs it occasionally, by hand, for
one run: after a source changes shape, or to backfill from the start.

## Considered Options

- **A spec field.** Rejected: a refresh is a one-off action, not a property of the DAG; a commit to set it and
  another to unset it would be needed.
- **Two params, a "full refresh" flag and a mode.** Rejected: two inputs for one choice.

## Decision

**Every `kind: dlt` DAG has one param, `refresh`: `null` (the default), `drop_sources`, `drop_resources` or
`drop_data`.** It is passed to `pipeline.run(refresh=...)` in every task of that run.

- `DltResourceOperator` takes `refresh` as a templated argument; `kind: dlt` sets it to `{{ params.refresh }}` and
  builds the DAG with `render_template_as_native_obj=True`, so `null` reaches dlt as `None`.
- The operator checks the rendered value against dlt's modes and fails the task on anything else.
- Native YAML Dags can declare the same param and pass the same template.

## Consequences

- A refresh is a trigger with a param, in the UI or API, and is recorded on the run.
- Each task has its own schema, so `drop_sources` drops only that task's table.
- Templated arguments of `kind: dlt` DAGs render as native objects.
