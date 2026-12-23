# Connections are named once, and a spec gives each its role

Partially superseded by [0029](0029-a-spec-may-own-its-connections-and-task-executor-config.md): a spec can
declare connections used only by that DAG.

Partially superseded by
[0026](0026-secrets-are-resolved-by-dlt-dbt-and-airflow-natively.md): a connection has no `secrets`; dlt
reads them under the connection's name.

Supersedes `kind: reverse_etl` of
[0022](0022-reverse-etl-loads-dbt-models-with-dlt-reading-through-the-warehouse-destination.md) (its
`relation_source` stays), the `sources` aliases of
[0023](0023-a-project-is-one-file-with-its-defaults-sets-and-environments.md), the `destinations` of
[0024](0024-destinations-are-named-in-the-project-file-and-their-asset-uris-are-derived.md), and the
`{connection: ...}` secret reference of [0013](0013-secrets-are-references-resolved-in-execute.md).

`airloom.yaml` held two lists of the systems specs touch, named by the role they played: `sources`, import paths of
dlt sources, and `destinations`, dlt destination types with their config. A system plays more than one role. A
warehouse is where ingestion writes, where dbt builds, and where reverse ETL reads, so reverse ETL had its own kind
(`kind: reverse_etl`) and its own word for the system it read (`warehouse`), and dbt took `warehouse` too.
"Warehouse" is not the term of any of the tools: dbt calls what it builds in a data platform, reached through a
connection profile, and in a Snowflake profile `warehouse` is the compute warehouse. A source carried no
configuration of its own: its arguments were written in every spec that loaded it, so two specs of one API
repeated its base URL and credentials.

`kind: reverse_etl` built the same DAG as `kind: dlt`: one `DltResourceOperator` per table, the same pipelines,
hints, adapters and `refresh` param. It differed only in its source, airloom's `relation_source`, which reads a
relation through the dlt destination that holds it.

## Considered Options

- **Keep `sources` and `destinations`, and name the read side `warehouse`.** Rejected: a system is listed by one of
  its roles, a third word names another, and the word is no tool's.
- **A neutral `platforms` list for destinations next to `sources`.** Rejected: a dlt source is configured like a
  destination (a type and its arguments) and still had none.
- **One `connections` list, each a dlt type with its config; a spec gives a connection its role.** Chosen.

## Decision

**`airloom.yaml` names every system once under `connections`, as a dlt `type` and the `config` dlt takes for it.
A spec names connections by role: `source` and `destination` for `kind: dlt`, `connection` for `kind: dbt`:**

```yaml
connections:
  github:
    type: my_sources.github:github_source   # an import path: a dlt source
    config: {org: my-org}                   # its arguments
    secrets: {access_token: {env: GITHUB_TOKEN}}
  bq_main:
    type: bigquery                          # anything else: a dlt destination type
    config: {project_id: my-project, location: EU}
    staging: {type: filesystem, config: {bucket_url: gs://my-bucket/dlt}}
  crm:
    type: doris
    config: {credentials: doris://loader@doris-fe:9030/}
```

```yaml
kind: dlt              # ingestion
source: github
destination: bq_main
---
kind: dlt              # reverse ETL: reading a connection's relations
source: bq_main
source_kwargs: {manifest: dbt/manifests/shop.json}   # or {dataset: raw}
destination: crm
---
kind: dbt
connection: bq_main    # where dbt builds, which names its models' assets
```

- A `type` with a `:` is an import path of a dlt source; its `config` and `secrets` are its arguments, and a spec's
  `source_kwargs` and `source_secrets` add to them. An argument set by both the connection and the spec is an
  error, as is one that is both a value and a secret. A source takes no `staging`.
- Any other `type` is a dlt destination type, as before: its name is its dlt destination name and config section,
  where dlt reads its secrets (`DESTINATION__BQ_MAIN__CREDENTIALS__...`), so it takes no `secrets`. Its tables'
  asset URIs are derived from `type` and `config`.
- A destination connection named as a `source` is read for its relations by `relation_source`, through the
  destination, with its credentials. `source_kwargs` name the relations: `manifest`, a pinned dbt manifest whose
  models are the tables by name, or `dataset`, whose tables are read by name from the connection's own catalog;
  exactly one of the two, and `chunk_size`. Each task's inlet is the relation's asset.
- `columns` on a table selects the columns of a relation read; a dlt source's resource yields its own.
- A connection that holds no relations (a filesystem, a `@dlt.destination` sink) cannot be read or built in; a dlt
  source cannot be a destination or a dbt connection.
- A pipeline is named `<source>__<table>`, whatever the source's kind.
- An Airflow Connection field is referenced as `{airflow_connection: CONN_ID, field: FIELD}`, so the word
  `connection` in airloom means one of its connections.

## Consequences

- A system is configured once, under one name, whatever roles it plays; a load is one kind, with `source`,
  `destination`, `dataset` and `tables`.
- Two specs of one API share its config and secrets; two accounts of one API are two connections.
- Any table of a SQL destination can be loaded elsewhere with an inlet, whether or not dbt builds it.
- Whether a connection is a source or a destination is read off its `type`; a dlt destination type never has a
  `:`.
- Pipelines of former `kind: reverse_etl` specs are renamed from `reverse_etl__<model>` to `<source>__<model>`,
  and start with fresh state.
