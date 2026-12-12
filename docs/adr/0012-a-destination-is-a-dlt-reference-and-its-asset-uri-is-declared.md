# A destination is a dlt reference, and its asset URI is declared

Partially superseded by
[0024](0024-destinations-are-named-in-the-project-file-and-their-asset-uris-are-derived.md): destinations are
aliases in `airloom.yaml`, and their tables' asset URIs are derived, not declared.

A `kind: dlt` DAG must know at build time where each table lands, to give the table's task its asset; dlt needs the
destination only in `execute()`. dlt resolves any destination by name with `Destination.from_reference(type,
**config)`, and the same for staging.

Airflow has no single asset URI format. Each provider defines one per scheme: `bigquery://<project>/<dataset>/<table>`
from the Google provider, `postgres://<host>:<port>/<database>/<schema>/<table>` from the Postgres provider, `s3://`,
`gs://` and `file://` for files. Each maps its scheme to OpenLineage naming, which is itself defined per system.
Deriving a URI in code therefore needs code per destination.

## Considered Options

- **A typed model and a URI rule per destination in airloom.** Rejected: every destination dlt supports would need
  airloom code, and the URI rules would duplicate the providers'.
- **One airloom URI format for all destinations** (`dlt://<dataset>/<table>`). Rejected: it matches no provider's
  scheme, so lineage tools and other DAGs could not recognise the table.
- **A dlt reference with its arguments, plus a declared URI template.** Chosen.

## Decision

**A destination is a dlt destination name, the arguments of its factory, its optional staging (a dlt destination
name and its arguments), and an asset URI template:**

```yaml
# airloom.yaml, under environments.production
warehouse:
  type: bigquery
  config: {project_id: my-project, location: EU}
  staging: {type: filesystem, config: {bucket_url: gs://my-bucket/dlt}}
  asset_uri: bigquery://my-project/{dataset}/{table}
```

- `execute()` builds both with `Destination.from_reference(type, **config)`; airloom has no destination-specific
  code. Warehouse credentials are dlt's to resolve.
- `asset_uri` must contain the fields `{dataset}` and `{table}`, and may contain `{database}`. Each table's asset
  is the template filled in, written in the scheme of the provider that owns it. Only a dbt manifest gives a
  relation's database, so a dlt load with `{database}` in its destination's template is an error.
- `asset_uri` on a table overrides the template for that table.
- Values that differ per environment come from `${env.<key>}`, also inside strings, so a downstream schedule can
  read `bigquery://${env.project}/shop/orders`.

## Consequences

- Every dlt destination works without an airloom change, under dlt's own names and arguments.
- The URI scheme is the deployment's statement, kept next to the destination it describes; a deployment with the
  provider installed validates it when the DAG is parsed.
- A wrong `type` or argument fails when the task runs, with dlt's error.
