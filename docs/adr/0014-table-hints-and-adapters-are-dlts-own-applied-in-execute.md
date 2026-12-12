# Table hints and adapters are dlt's own, declared per table and applied in `execute()`

Sources ship sensible resource hints, but a load often needs more per deployment: a different primary key, write
disposition or column types (`resource.apply_hints`), destination-specific table options such as BigQuery
partitioning and clustering (dlt's destination adapters, `bigquery_adapter`, `athena_adapter`, `clickhouse_adapter`
and others in `dlt.destinations.adapters`), or a source-wide setting such as `max_table_nesting`. Without a place in
the spec, these end up as Python next to the DAG.

## Considered Options

- **Change the source code per deployment.** Rejected: a source is shared; partitioning a table in one warehouse is
  not the source's concern.
- **airloom's own hint vocabulary, or a typed model per adapter.** Rejected: a second language for what dlt already
  names, and airloom code for every destination.
- **dlt's argument names, applied to the selected resource in `execute()`.** Chosen.

## Decision

**A table may declare `hints` (passed to `apply_hints`) and `adapters` (each passed to dlt's adapter of that name); a
spec may declare `source_settings` (set on the source object):**

```yaml
source_settings:
  max_table_nesting: 0
tables:
  balances:
    hints:
      primary_key: [id]
      write_disposition: merge
      columns: {amount: {data_type: decimal}}
    adapters:
      bigquery: {partition: updated_at, cluster: [account_id], table_description: Account balances}
```

- `hints`: `table_name`, `write_disposition`, `primary_key`, `merge_key`, `columns`, `schema_contract`, with dlt's
  values, including dlt's dictionary forms (`{disposition: merge, strategy: scd2}`), and `incremental`, the
  arguments of `dlt.sources.incremental` (`cursor_path`, `initial_value`, `lag`, `range_start`, ...), passed to
  `apply_hints` as dlt's `IncrementalArgs`. An argument the spec leaves out keeps dlt's default.
- `adapters`: a map from adapter name to its arguments. `<name>` is applied with
  `dlt.destinations.adapters.<name>_adapter(resource, **arguments)`; a name dlt does not have is an error when the
  DAG is built.
- `source_settings`: `max_table_nesting`, `root_key`, `schema_contract`.
- `execute()` applies them after selecting the table and naming the schema, before the run.
- `table_name` renames the loaded table; the asset URI follows it, while the task id and pipeline name keep the
  resource's name.

## Consequences

- No hint needs Python next to a spec, every dlt adapter is available, and the names match dlt's documentation.
- Adapter arguments are dlt's to validate, when the task runs.
- Hints that take code (callables, a custom `last_value_func`) are not expressible; a source that needs them is
  changed in its own code.
