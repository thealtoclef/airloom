# A project is one file, with its defaults sets and environments

Partially superseded by
[0024](0024-destinations-are-named-in-the-project-file-and-their-asset-uris-are-derived.md): the project file names
destinations instead of holding environments.

Partially superseded by
[0025](0025-connections-are-named-once-and-a-spec-gives-each-its-role.md): `sources` are connections, each with its own config.

A bundle had three kinds of shared file: `airloom.yaml` registered environment names, defaults sets by file and
aliases; each defaults set was a file under `defaults/`; each environment's values were a file under `envs/`. A
reader followed three files and a registry entry to see what a spec gets, and a new environment or defaults set
meant a new file plus a registry line naming it. Staging was a separate `${env.*}` value that every loading spec
repeated next to its destination, although it belongs to how that destination is reached.

## Considered Options

- **A file per defaults set and per environment**, as before. Rejected: the registry entries only point at files,
  and the shared configuration of a project is spread over many small files.
- **Import paths in specs instead of aliases.** Rejected: a source shared by many specs would repeat its path in
  each, and a module move would touch every one of them.
- **One project file holding aliases, defaults sets and environments, with staging inside its destination.**
  Chosen.

## Decision

**`airloom.yaml` is the whole shared configuration of a bundle:**

```yaml
sources:
  spanner: my_sources.spanner:spanner_source
callables:
  alert_on_failure: my_alerts:on_failure
defaults:
  ingest:
    default_args: {pool: ingest, retries: 2, on_failure_callback: alert_on_failure}
    dlt_config: {runtime.request_timeout: 120}
environments:
  production:
    warehouse:
      type: bigquery
      config: {project_id: my-project, location: EU}
      staging: {type: filesystem, config: {bucket_url: gs://my-bucket/dlt}}
      asset_uri: bigquery://my-project/{dataset}/{table}
  stage:
    warehouse: {...}
```

- `sources` and `callables` are aliases: a spec names a source or callable by alias only, so a path is written once.
- `defaults` maps each defaults set's name to its content.
- `environments` maps each environment's name to its values. The importer's `environment` kwarg selects one, and a
  spec reads its values as `${env.<key>}`. An environment that is not declared is an error.
- A destination's `staging` is part of the destination. A spec names the destination; its staging comes with it.
- An error in a defaults set or an environment value is reported at its line in `airloom.yaml`.

## Consequences

- A bundle is `airloom.yaml`, specs and dbt manifests; the JSON Schema of `airloom.yaml` covers defaults sets and
  environments.
- Every environment's values sit side by side, so a difference between stage and production is visible in one diff.
- A project with many environments or defaults sets has one long file.
