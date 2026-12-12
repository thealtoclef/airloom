# Destinations are named in the project file, and their tables' asset URIs are derived

Partially superseded by
[0025](0025-connections-are-named-once-and-a-spec-gives-each-its-role.md): destinations are connections, named under
`connections`, and `warehouse` is `connection` in `kind: dbt` and `source` in a load.

Supersedes the declared `asset_uri` template of
[0012](0012-a-destination-is-a-dlt-reference-and-its-asset-uri-is-declared.md) and the environments of
[0023](0023-a-project-is-one-file-with-its-defaults-sets-and-environments.md).

A destination was a value under `environments.<environment>` in `airloom.yaml`, read by specs as
`${env.<key>}`, with an `asset_uri` template written by hand next to it. The environment block fixed every
destination to one deployment, although a deployment may use several warehouses and the same warehouse is shared by
many specs. The template restated, in a format each author chose, where the destination's `config` already says its
tables are: `bigquery://my-project/{dataset}/{table}` next to `project_id: my-project`. Nothing kept the two in step,
and nothing made two authors write the same URI for the same table.

Airflow's providers and OpenLineage name a table by its physical location, all in one shape:
`bigquery://{project}/{dataset}/{table}`, `snowflake://{account}/{database}/{schema}/{table}`,
`postgres://{host}:{port}/{database}/{schema}/{table}`, `trino://{host}:{port}/{catalog}/{schema}/{table}`. That
is `{scheme}://{server}/{catalog}/{schema}/{table}`, where a warehouse whose catalog is its address has no server.
Doris and DuckDB have no registered scheme; Doris is `{catalog}.{database}.{table}` behind a frontend host, like
Trino. dlt names a destination's location only for its own fingerprinting (`data_location()`), in no common format.

## Considered Options

- **Keep environments, with an `asset_uri` template per destination.** Rejected: destinations are fixed per
  deployment, and a URI is authored where it can be derived.
- **A declared location per destination** (`location: bigquery://my-project`), with airloom appending the schema
  and table. Rejected: it restates the project or host the `config` already holds.
- **Read the location from dlt's resolved configuration.** Rejected: resolving reads dlt's config providers
  (environment variables, `secrets.toml`), which a build must not, and `data_location()` is not a URI.
- **Destination aliases in the project file, with each table's URI derived from the destination's `type` and
  `config` by Airflow's convention.** Chosen.

## Decision

**`airloom.yaml` names destinations as it names sources and callables, and a spec refers to one by its alias:**

```yaml
destinations:
  warehouse:
    type: bigquery
    config: {project_id: my-project, location: EU}
    staging: {type: filesystem, config: {bucket_url: gs://my-bucket/dlt}}
  crm:
    type: doris
    config: {credentials: doris://loader@doris-fe:9030/}
```

```yaml
destination: warehouse   # kind: dlt and kind: reverse_etl
warehouse: warehouse     # kind: dbt and kind: reverse_etl, where dbt builds its relations
```

- The alias is the dlt destination name: `execute()` builds `Destination.from_reference(type,
  destination_name=<alias>, **config)`, so each alias reads its own config section and secrets
  (`DESTINATION__WAREHOUSE__CREDENTIALS__...`), and two destinations of one type can hold different credentials.
- Each table's asset URI is `{scheme}://{server}/{catalog}/{schema}/{table}`, derived from `type` and `config`:

  | type | URI |
  |---|---|
  | `bigquery` | `bigquery://{project_id}/{dataset}/{table}` |
  | `snowflake` | `snowflake://{account}/{DATABASE}/{SCHEMA}/{TABLE}`, folded to upper case as Snowflake folds |
  | `postgres`, `redshift`, `mssql` | `{type}://{host}:{port}/{database}/{schema}/{table}` |
  | `doris` | `doris://{host}:{port}/internal/{database}/{table}` |
  | `duckdb` | `duckdb://{file stem}/{schema}/{table}`, the catalog DuckDB names after the file |
  | `filesystem` | `{bucket_url}/{dataset}/{table}` |

- A `@dlt.destination` sink (`type: destination`) hands rows to a function and keeps no table, so its tasks have no
  outlet, and it cannot be a warehouse.

- Only values written in `config` are read, credentials through dlt's own credentials class for the type. A
  destination that does not name its location there (a BigQuery `project_id`, a host, a database file) is an error
  at its line in `airloom.yaml`, as is a type with no convention, on every spec of the bundle.
- A loaded table is named as dlt's default naming writes it (`CustomerOrders` is `customer_orders`). A dbt relation
  is named by its manifest entry: its database is the catalog, the destination's own when the manifest has none;
  Doris has one namespace level, so a Doris relation is always in the `internal` catalog.
- The importer takes one kwarg, `project_file`. There are no environments: a deployment whose destinations differ
  tracks its own bundle ref.

## Consequences

- No asset URI is written by hand. A downstream schedule names a table by the warehouse that holds it, in the
  scheme of the provider that owns it.
- A destination's location is written once, in its `config`, and a spec's destination is one word.
- A dlt destination type airloom has no convention for cannot be used until one is added; the convention is per
  type, so adding one is a row of code and a test.
- Per-deployment values are no longer a feature of the bundle. A secret stays in dlt's providers under the
  alias's section; a location that differs per deployment means a bundle per deployment.
