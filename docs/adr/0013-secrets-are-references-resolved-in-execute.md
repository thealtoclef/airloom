# Secrets are references in the spec, resolved in `execute()`

Partially superseded by
[0025](0025-connections-are-named-once-and-a-spec-gives-each-its-role.md): an Airflow Connection field is referenced as
`{airflow_connection: CONN_ID, field: FIELD}`.

A dlt source declares its secrets as arguments defaulting to `dlt.secrets.value`, which dlt resolves from its config
providers when the source is called: environment variables named `SOURCES__<SOURCE>__<ARG>`, `secrets.toml`,
vaults. Deployments rarely store secrets under dlt's names. They expose them as worker environment variables with
their own names, often synced from a vault, or as Airflow Connections behind a secrets backend.

A spec must say which secret feeds which argument, must never hold the value, and the build must not read it.

## Considered Options

- **Leave it to dlt's providers.** Rejected as the only way: the deployment would have to rename every secret to
  dlt's scheme, and the spec would not show which secrets a DAG needs.
- **Resolve secrets at build time and pass the values to the operator.** Rejected: impure, and the values would be
  serialized into the DAG.
- **Typed references, resolved in `execute()`.** Chosen.

## Decision

**A `kind: dlt` spec maps source arguments to secret references under `source_secrets`. Each reference names
exactly one place:**

```yaml
source_kwargs:
  org: my-org
source_secrets:
  private_key: {env: GITHUB_APP_PRIVATE_KEY}
  api_token: {connection: shop_api, field: password}
```

- `{env: NAME}` reads the worker's environment variable `NAME`.
- `{connection: CONN_ID, field: FIELD}` reads `login`, `password`, `host`, `port` or `schema` of an Airflow
  Connection through the Task SDK, which goes through the deployment's secrets backends.
- `DltResourceOperator` resolves every reference in `execute()` and passes the values as keyword arguments when it
  calls the source, so dlt uses them as given. A reference that does not resolve fails the task, naming it.
- An argument in both `source_kwargs` and `source_secrets` is an error.

## Consequences

- The spec documents every secret a DAG needs, by name; no value reaches the serialized DAG.
- Arguments that are not listed are still resolved by dlt's own providers when the source is called, which is
  dlt's behaviour.
- A source that reads a Connection itself keeps taking its conn id as an ordinary `source_kwargs` value.
