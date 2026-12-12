# Reverse ETL loads dbt models with dlt, reading through the warehouse's dlt destination

Partially superseded by
[0025](0025-connections-are-named-once-and-a-spec-gives-each-its-role.md): reverse ETL is a `kind: dlt` spec whose source is a
connection that holds relations; `relation_source` reads them as decided here.

Reverse ETL copies tables dbt built to the systems that act on them: an application database, a search index, a
SaaS API, files. It is a load like any other, with a dbt model as its source, so it should keep what `kind: dlt`
gives a load: one task per table, its own pipeline and incremental state, any dlt destination with its hints and
adapters, a `refresh` param, and an asset per table. It should also wait on the models it reads.

dlt offers three ways to read a table back:

- `sql_table` from `dlt.sources.sql_database` reads through SQLAlchemy. It needs a SQLAlchemy URL and dialect for
  the warehouse, a second set of credentials next to the dlt destination's, and the dialect has to keep up with the
  warehouse: with DuckDB 2.0 and duckdb-engine 0.17, table reflection fails.
- `dlt.dataset(destination, dataset)` reads through the destination's own SQL client, with the credentials dlt
  already resolves, for every SQL destination dlt supports. It writes the query in the destination's dialect,
  pushes an incremental's range down (`Relation.incremental`) and returns Arrow batches. It queries only tables a
  dlt schema knows, with their column types; a dbt model is not in the warehouse's dlt schema, but the destination
  client reads any table's columns and types from the warehouse (`get_storage_tables`).
- The destination's SQL client runs any query, but the query, its quoting, literals and the incremental's range
  would then be airloom's to write.

## Considered Options

- **A reverse ETL helper configured in dbt `meta`, as some dlt distributions ship.** Rejected: not in released
  dlt, and it moves the DAG's shape out of the bundle into the dbt project.
- **`sql_table`.** Rejected: a second credential per warehouse and a dialect dependency that lags the warehouse.
- **A spec that names a reader source.** Rejected: every spec would map manifest fields onto that reader's argument
  names.
- **A built-in source that writes its own SQL for the warehouse destination's SQL client.** Rejected: it
  re-implements what dlt's dataset does, the dialect, quoting and incremental rules included.
- **A built-in dlt source that reads a relation through dlt's dataset on the warehouse destination.** Chosen.

## Decision

**A `kind: reverse_etl` spec names a pinned manifest, the warehouse destination it reads from, and the dbt models to
load; each model is one `DltResourceOperator` task reading airloom's `relation_source`:**

```yaml
kind: reverse_etl
dag_id: reverse_etl__crm
owner: growth
defaults: ingest
manifest: dbt/manifests/shop.json
warehouse: warehouse
destination: crm
dataset: crm
schedule:
  assets: [bigquery://my-project/marts/customers]
models:
  customers:
    columns: [customer_id, email, lifetime_value, updated_at]
    hints:
      primary_key: [customer_id]
      write_disposition: merge
      incremental: {cursor_path: updated_at, lag: 172800}
```

- A model is found by name among the manifest's models, seeds and snapshots; an unknown, ambiguous or ephemeral
  model is an error when the DAG is built.
- `relation_source(warehouse, schema, table, columns, chunk_size)` builds the warehouse with
  `Destination.from_reference` under its alias, reads the columns and types of `schema.table` (the node's schema and alias) from the
  warehouse, declares them in a dlt schema with `direct` naming so dbt's names are kept, and reads the table with
  `dlt.dataset(...).table(...)`: all columns, or `columns`, as Arrow batches of `chunk_size` rows (default 50 000).
  Its resource is named `table`, which is therefore the loaded table's name unless a `table_name` hint renames it.
- An `incremental` hint is pushed down with dlt's `Relation.incremental` without advancing it, and the resource's
  incremental then deduplicates and keeps the cursor in the pipeline's state. `row_order` orders the query as in
  `sql_table`. The cursor must be a column name.
- Each task's inlet is the model's asset, named by where the warehouse keeps it; its outlet is the loaded table's
  asset, named by where the destination keeps it.
- The pipeline is named `reverse_etl__<model>`, and its schema after it.
- Everything else is `kind: dlt`'s: destinations, staging, `dlt_config`, `source_settings`, hints, adapters, the
  `refresh` param, defaults sets.

## Consequences

- The warehouse is described once, in `airloom.yaml`, and used to write (dlt), to name assets (dlt, dbt) and to
  read (reverse ETL).
- Any destination dlt has, including `@dlt.destination` sinks referenced as `destination` with a
  `destination_callable`, is a reverse ETL target without airloom code; a sink's tasks have no outlet.
- airloom writes no SQL; the query is dlt's, in the warehouse's dialect, with literals cast to the cursor's type.
- The warehouse must be a dlt SQL destination, and workers need pyarrow (in the `airloom[dlt]` extra).
- A model is read from the catalog the warehouse destination is configured with: its BigQuery project, Snowflake
  database or Databricks catalog. A model dbt builds in another catalog fails its task with both names, and is read
  by a spec whose `warehouse` is configured for that catalog. A destination whose table names carry no catalog
  (DuckDB, Postgres) reads from the database it connects to.
- With `on_cursor_value_missing: raise`, dlt's default, the pushed-down query leaves out rows without a cursor
  value, and dlt logs a warning: SQL cannot raise on a row.
- Each run reads the relation's columns from the warehouse's information schema once.
- A dbt model with several versions has one node per version under the same name, so it is ambiguous and cannot
  be loaded until a spec can name a version.
