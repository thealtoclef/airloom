# A dbt model is an asset derived from the pinned manifest

Assets flow through every kind: dlt loads tables, dbt builds models from them, reverse ETL copies models out. A
consumer of a dbt model, another dbt DAG or a reverse ETL DAG, schedules on that model's asset, so the asset must
exist at parse time and its URI must be the one the consumer writes.

On Airflow 3, Cosmos emits model assets only at run time, through an `AssetAlias`, with URIs computed from
OpenLineage namespaces. They are unknown until a model has run, absent from the asset graph before that, and their
scheme is not the one `kind: dlt` writes for a table in the same warehouse.

The manifest pinned in the bundle already names every relation a DAG builds: each model, seed and snapshot has its
`database`, `schema` and `alias`. Ephemeral models build no relation.

## Considered Options

- **Cosmos's run-time assets.** Rejected: invisible until the first run, and named differently from the same table
  loaded by dlt.
- **One asset per dbt DAG.** Rejected: a consumer would wait on the whole project instead of the model it reads.
- **Static outlets from the manifest, named by where the warehouse keeps each relation.** Chosen.

## Decision

**A `kind: dbt` spec names the destination dbt builds in, and every model, seed and snapshot the DAG renders gets
an outlet named by where that warehouse keeps it:** the node's `database` is the catalog, its `schema` the schema and
its `alias` the table.

```yaml
warehouse: warehouse      # e.g. bigquery://my-project/marts/customers for model customers in schema marts
```

- The outlet goes on the last task of the node: the test task when tests run after each model, otherwise the task
  that builds it. A consumer starts only after the model's tests have passed.
- Ephemeral models get no outlet.
- A node without a `database` in the manifest is in the warehouse's own catalog.
- Cosmos's own dataset emission is turned off (`emit_datasets=False`), so each model has one asset.

## Consequences

- `kind: dlt` and `kind: dbt` name tables by the same convention, so a dlt table rebuilt by dbt under the same
  schema and name is the same asset.
- Models appear in Airflow's asset graph as soon as the DAG is parsed, and the plan diff shows each model's asset.
- A model built in another database or project is named by it, not by the warehouse's own catalog.
