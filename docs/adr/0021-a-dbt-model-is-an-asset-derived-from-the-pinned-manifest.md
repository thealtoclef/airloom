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
- **Static outlets from the manifest and the warehouse's URI template.** Chosen.

## Decision

**A `kind: dbt` spec has an `asset_uri` template, and every model, seed and snapshot the DAG renders gets an outlet
filled in from the manifest:** `{dataset}` is the node's `schema`, `{table}` its `alias`, and the optional
`{database}` its `database`.

```yaml
asset_uri: ${env.warehouse.asset_uri}     # e.g. bigquery://my-project/{dataset}/{table}
```

- The outlet goes on the last task of the node: the test task when tests run after each model, otherwise the task
  that builds it. A consumer starts only after the model's tests have passed.
- Ephemeral models get no outlet.
- A node without a `database` in the manifest (some adapters have none) fails the build if the template has
  `{database}`.
- Cosmos's own dataset emission is turned off (`emit_datasets=False`), so each model has one asset.

## Consequences

- The same template serves `kind: dlt` and `kind: dbt`, so a table and the models built from it share one URI
  scheme, and a dlt table rebuilt by dbt under the same schema and name is the same asset.
- Models appear in Airflow's asset graph as soon as the DAG is parsed, and the plan diff shows each model's asset.
- A project that writes to several databases needs `{database}` in its template, and then cannot share it with a
  dlt load, which has no database to fill in.
