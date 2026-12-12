# Secrets are resolved by dlt, dbt and Airflow natively

Supersedes [0013](0013-secrets-are-references-resolved-in-execute.md), and the `secrets` of a connection in
[0025](0025-connections-are-named-once-and-a-spec-gives-each-its-role.md).

airloom resolved secrets of its own: a source's `secrets` and a spec's `source_secrets` were references to a worker
environment variable or an Airflow Connection field, read in `execute()` and passed to the source as arguments. A
destination's secrets were read by dlt itself, under the connection's name, and dbt's by dbt, from `env_var()` in
`profiles.yml`. A secret so had a different path for each tool and role, and a new store (a vault) would have
been a fourth mechanism in airloom.

Each tool already reads secrets on its own:

- dlt resolves a source's or destination's secret arguments from its config providers: environment variables
  (`SOURCES__<SECTION>__<ARG>`, `DESTINATION__<NAME>__CREDENTIALS__...`), `secrets.toml`, Airflow Variables, and
  Google or AWS secret managers, with a plugin hook for other vaults. It does not read Airflow Connections.
- dbt reads `env_var()` in `profiles.yml`; Cosmos can also map an Airflow Connection to a profile.
- Airflow resolves Connections and Variables through its secrets backend, which may be HashiCorp Vault or a cloud
  secret manager.
- Kubernetes, External Secrets or a Vault agent put secrets into a worker's environment, where all three read them.

## Considered Options

- **Keep airloom's references.** Rejected: a store airloom does not know needs airloom code, and the references
  only apply to dlt sources.
- **Add secret stores to airloom (a vault client).** Rejected: dlt and Airflow already integrate them.
- **airloom resolves no secret: each tool resolves its own, and airloom only names where each tool looks.** Chosen.

## Decision

**airloom reads and passes no secret. A connection's secrets are resolved by dlt under the connection's name, and
dbt's by dbt from its `profiles.yml`:**

```yaml
connections:
  github_a:
    type: my_sources.github:github_source
    config: {org: org-a}           # SOURCES__GITHUB_A__ACCESS_TOKEN
  github_b:
    type: my_sources.github:github_source
    config: {org: org-b}           # SOURCES__GITHUB_B__ACCESS_TOKEN
  bq_main:
    type: bigquery
    config: {project_id: my-project}   # DESTINATION__BQ_MAIN__CREDENTIALS__...
```

- A source connection's `type` is a `@dlt.source`; it is called with its config section set to the connection's
  name (`with_args(section=<name>)`), so dlt reads its secret arguments under `SOURCES__<NAME>__`, from any of its
  providers. A `type` that is not a dlt source is an error at its line in `airloom.yaml`.
- A destination connection's name is its dlt destination name, as before.
- `DltResourceOperator` takes `source_section` instead of `source_secrets`; it is unset, dlt's own section, unless
  given.
- `kind: dbt` keeps `profiles.yml` in the bundle, with `env_var()` for its secrets.

## Consequences

- One contract for every tool: the worker's environment or the tool's own providers. A vault is wired into the
  platform (an Airflow secrets backend, a dlt provider, injected environment variables), not into airloom.
- Two connections of one source read separate secrets.
- A source must be a `@dlt.source` factory; a plain function returning a source is not one.
- A secret held only as an Airflow Connection field is not read by dlt; it moves to the environment, dlt's Airflow
  Variable provider (`dlt_secrets_toml`), or a secret manager dlt reads.
