# airloom

airloom is an Airflow Dag importer. Each `*.airloom.yaml` file in a Dag bundle becomes one DAG, built from native
dlt, Cosmos and Airflow 3 features: per-table assets, Task SDK operators, Dag versioning. A broken spec is an
import error on that file, and the Code tab shows the YAML you wrote.

It plugs into Airflow 3.4's Dag importers (AIP-85), which let a Dag processor read any file format: the Dag
processor hands each spec to airloom, which returns the DAG itself, with no Python file generating it. A spec is
airloom's own format, describing tables, connections and a schedule, not Airflow's task-level YAML Dags, which can
run in the same bundle.

## What it is

- **Specs, not templates**: a spec says what should exist (tables, schedule, destination, owner). Airflow loads it
  directly; nothing is rendered or synced.
- **Explicit**: every connection, callable and defaults set is named in a file. No discovery, no
  fallbacks, no values read from Variables or the environment while building a DAG.
- **Deterministic**: the same commit gives the same serialized DAG on every host, so Dag versions change only on
  real changes.
- **Asset-aware**: every table a DAG writes is an asset (a dlt table, a dbt model), and any DAG can run on a cron, on
  the assets it reads, or both.

| Kind  | Builds |
|-------|--------|
| `dlt` | a dlt source's resources, or a connection's relations (reverse ETL), split when the DAG runs into dlt's groups of linked resources, a task each with its own dlt pipeline and schema, and an asset per table written |
| `dbt` | a Cosmos `DbtTaskGroup` from a manifest pinned in the bundle, each model, seed and snapshot an asset |

## Quickstart

```bash
pip install "airloom[dlt,dbt]"
```

`airloom[dlt]` installs `dlt-core[parquet]` (the Cake dlt fork) with pyarrow. To run another dlt build that ships
the same `dlt` package, install `airloom[dbt]`, that build and pyarrow instead.

Register the importer on the Dag processor, the workers and the CLI:

```ini
[dag_processor]
dag_importer_configs = [
    {"classpath": "airloom.importer.AirloomDagImporter", "extensions": [".airloom.yaml"],
     "kwargs": {"project_file": "airloom.yaml"}}
]

[cosmos]
enable_cache = False
```

Airflow's own YAML Dag importer (`YamlDagImporter`, off by default) cannot share a bundle with airloom in Airflow
3.4: workers parse with safe mode off, where it claims every `.yaml` file, specs included, so their tasks fail to
find their Dag. To use both, give each its own bundle and register each importer only on its bundle, with the
`importers` key of that bundle's entry in `dag_bundle_config_list`.

## A Dag bundle

```
airloom.yaml                 # connections, callables and defaults sets
dags/<domain>/*.airloom.yaml # specs
dbt/manifests/*.json         # pinned dbt manifests
dbt/profiles.yml
```

```yaml
# airloom.yaml
connections:                   # systems shared by specs; a spec gives each its role
  shop:
    type: my_sources.shop:shop_source   # an import path: a @dlt.source, called with config
    config: {store: main}               # api_token from SOURCES__SHOP__API_TOKEN
  warehouse:
    type: bigquery             # anything else: a dlt destination type; the name is its dlt destination name
    config: {project_id: my-project, location: EU}
    staging: {type: filesystem, config: {bucket_url: gs://my-bucket/dlt}}
  crm:
    type: postgres
    config: {credentials: postgresql://loader@crm-db:5432/crm}   # password from DESTINATION__CRM__CREDENTIALS__PASSWORD

callables:
  alert_on_failure: my_alerts:on_failure
  alert_on_dbt_warning: my_alerts:on_dbt_warning

defaults:                      # named defaults sets; a spec opts into one with `defaults: <name>`
  ingest:
    default_args:              # Airflow's BaseOperator arguments; durations in seconds
      queue: ingest
      retries: 2
      retry_delay: 300
      on_failure_callback: alert_on_failure
      executor_config: {pod_template_file: /opt/airflow/pod_templates/ingest.yaml}
    tags: [ingest]
    dlt_config:                # dlt's own config keys, applied to each run
      runtime.request_timeout: 120
  transform:
    default_args: {queue: dbt, retries: 1}
    cosmos:                    # Cosmos's own execution mode and operator_args
      execution_mode: kubernetes
      operator_args:
        image: registry.example.com/dbt:1.4.0
        namespace: dbt
        pod_template_file: /opt/airflow/pod_templates/dbt.yaml
```

`defaults` sets hold shared configuration. A spec may override its selected set per key with its own
`default_args` and, for `kind: dlt`, `dlt_config`; the spec wins for matching keys and keeps the set's other keys.
Tags combine. Top-level `executor_config` is shorthand for `default_args.executor_config`; setting both in one spec
is an error.

A spec can also declare `connections` for systems used only by that DAG, under the same `type`, `config` and
`staging` shape. Local names cannot shadow shared connections.

```yaml
# dags/shop/dlt__shop.airloom.yaml
kind: dlt
dag_id: dlt__shop
owner: data-platform
defaults: ingest
default_args:
  retries: 4                 # overrides ingest's retries for this DAG; other defaults remain
schedule:
  cron: "0 2 * * *"
  timezone: Europe/Berlin
source: shop                   # its config is the source's arguments; source_kwargs add to them
destination: warehouse         # its staging comes with it; tables are assets bigquery://my-project/shop/<table>
dataset: shop
resources:                     # omit to load every resource of a dlt source; list names to select or hint
  users: {}
  user_details: {}
  orders:                      # dlt's own hint names
    hints:
      primary_key: [id]
      write_disposition: merge
      incremental: {cursor_path: updated_at, lag: 3600}
    adapters:                  # dlt.destinations.adapters.<name>_adapter
      bigquery: {partition: created_at, cluster: [user_id]}
```

```yaml
# dags/shop/dbt__shop.airloom.yaml
kind: dbt
dag_id: dbt__shop
owner: analytics
defaults: transform
project_name: shop
manifest: dbt/manifests/shop.json
project_dir: /opt/dbt/shop
profiles_yml: dbt/profiles.yml
profile: shop
target: production
dbt_executable: dbt
connection: warehouse          # where dbt builds: one asset per model, where the connection keeps it
select: [path:models/marts]
test_behavior: after_each
dbt_vars: {lookback_days: "{{ params.lookback_days }}"}
on_warning_callback: alert_on_dbt_warning
params:                        # Airflow Params: default, description, JSON Schema
  lookback_days: {default: 2, type: integer, minimum: 0}
schedule:
  assets:
    - bigquery://my-project/shop/users
    - bigquery://my-project/shop/orders
```

```yaml
# dags/shop/reverse_etl__crm.airloom.yaml
kind: dlt                      # reverse ETL is a load whose source is a connection's relations
dag_id: reverse_etl__crm
owner: growth
source: warehouse              # read through dlt's own client for it, with its credentials
source_kwargs:
  manifest: dbt/manifests/shop.json   # tables are dbt models by name; or dataset: <schema> for its tables
destination: crm               # postgres://crm-db:5432/crm/crm/customers
dataset: crm
schedule:
  assets: [bigquery://my-project/marts/customers]
resources:                     # a resource per model, read by name; the models' assets are inlets
  customers:
    columns: [customer_id, email, lifetime_value, updated_at]
    hints:
      primary_key: [customer_id]
      write_disposition: merge
      incremental: {cursor_path: updated_at}   # pushed down as a WHERE, state kept by dlt
```

The airloom operators also work in native Airflow YAML Dags, in a bundle of their own (see above):

```yaml
$schema: https://airflow.apache.org/schemas/dag/2026-10-30.json
dag_id: shop_orders
tasks:
  - id: orders
    uses: airloom.operators.dlt.DltSourceOperator
    with:
      source: my_sources.shop:shop_source
      source_section: shop     # the dlt config section its secrets are read under
      resource_group: {orders: {}}   # the resources this task loads, with their hints
      pipeline_name: shop__orders
      destination:
        name: warehouse
        type: duckdb
        config: {credentials: /data/warehouse.duckdb}
      dataset_name: shop
```

A `kind: dlt` DAG splits its source as dlt's own Airflow helper decomposes one, into groups of linked resources: a
parent with every transformer it feeds, since dlt extracts a transformer with its parents. The split happens when
the DAG runs, because building a DAG never calls the source: the first task, `load_first`, calls it, loads the
first group, which creates the dataset and dlt's own tables, and hands the other groups to `load`, mapped one
task per group. Each group has its own pipeline, named after the resource it hangs off, and retries on its own.
For a dlt source, omit `resources` to load every resource it defines; list names only when selecting a subset or
giving resource hints and adapters. A listed resource is named as its source names it, quoted when YAML would read
it as a number, and must pass dlt's check for a pipeline name, since it can name one. A relation read (a destination
connection as `source`) still requires one resource per relation. Each table a run writes is an asset event through
an asset alias named after the dataset, so a resource that routes its rows to many tables, as a CDC source does,
needs no list of them.

Every table's asset is named by where its destination keeps it, in the shape Airflow's providers and OpenLineage
use, `{scheme}://{server}/{catalog}/{schema}/{table}`: `bigquery://{project}/{dataset}/{table}`,
`snowflake://{account}/{database}/{schema}/{table}`, `postgres://{host}:{port}/{database}/{schema}/{table}` (also
`redshift`, `mssql`), `doris://{host}:{port}/internal/{database}/{table}`, `duckdb://{file stem}/{schema}/{table}`
and `{bucket_url}/{dataset}/{table}` for files. The location is read from the destination's `config`, so it must
name its project, host or file there; a `@dlt.destination` sink keeps no table and has no asset.

Every dlt DAG has a `refresh` param (`drop_sources`, `drop_resources`, `drop_data`) to reset its
pipelines for one run, and every dbt DAG a `full_refresh` param that passes `--full-refresh` to dbt.

A dlt replication source can split its initial snapshot across runs with `max_snapshot_chunks_per_run` in
`source_kwargs`. `loop` repeats the DAG's loads in an Airflow task loop until no initial snapshot is pending, each
iteration a dlt run with its own task instances, timeout and logs. Without `max_snapshot_chunks_per_run` a snapshot
completes in one run, so the loop stops after its first iteration. Once the snapshot is complete, a DAG run is one
iteration.

```yaml
source_kwargs:
  max_snapshot_chunks_per_run: 20
loop:
  max_iterations: 20
  executor: CeleryExecutor  # optional: the loop gate's executor
  queue: default            # optional: the loop gate's queue
```

`max_iterations` is required. One DAG run loads at most `max_iterations × max_snapshot_chunks_per_run` chunks: with
chunks of 100k rows, 20 × 20 × 100k = 40M rows. A DAG run that reaches `max_iterations` with a snapshot still pending
succeeds, with the reason shown on its last iteration: every iteration committed its progress, and the next DAG run
continues the snapshot. The loop's gate task reads the loads' snapshot reports directly; there is no separate
snapshot-check task. By default the gate inherits the DAG's `default_args`; `loop.executor` and `loop.queue` let that
small gate task run on a lighter executor.

Each iteration emits its tables' asset events, so a DAG scheduled on them can start before the snapshot is
complete, as it can when a snapshot is split across DAG runs without a loop.

Reset a looped DAG with the `refresh` param, which applies to the first iteration only. A source's own reset
argument in `source_kwargs` is passed to every run, so it restarts the snapshot every iteration.

## CLI

```bash
airloom validate path/to/bundle --project-file airloom.yaml
airloom plan path/to/bundle --base origin/main --project-file airloom.yaml
airloom schema schemas/       # JSON Schemas for editors: airloom.yaml and specs
```

`validate` imports every spec through the same importer the Dag processor runs, prints each error as
`file:line:column: message`, and exits non-zero on any error. `plan` builds the bundle at a git ref and in the
working tree and prints, as Markdown for a PR comment, every DAG that changes, including through shared files, as a
diff of Airflow's serialized DAG. Neither needs secrets.

`schema` writes the JSON Schemas of `airloom.yaml` and of specs, generated from the pydantic models that validate
them, so they always match the installed airloom. Map them in your editor for completion and inline errors, as
in VS Code with the YAML extension (`.vscode/settings.json`):

```json
{
  "yaml.schemas": {
    "schemas/airloom.schema.json": "airloom.yaml",
    "schemas/spec.schema.json": "*.airloom.yaml"
  }
}
```

Regenerate them after upgrading airloom.

## Secrets

airloom reads no secret. Each tool resolves its own, so any store works without airloom code:

- dlt reads a connection's secrets under the connection's name, `SOURCES__<NAME>__<ARGUMENT>` and
  `DESTINATION__<NAME>__CREDENTIALS__...`, from any of its config providers: environment variables, Airflow
  Variables (`dlt_secrets_toml`), Google or AWS secret managers, or a provider plugin.
- dbt reads `env_var()` in the bundle's `profiles.yml`.
- Airflow reads its Connections and Variables through its secrets backend, Vault included.

Put secrets into the workers' environment (Kubernetes Secrets, External Secrets, a Vault agent) and dlt and dbt
both read them.

## Kubernetes task pods

For a KubernetesExecutor task, set `executor_config.pod_override` under the selected defaults set's `default_args`,
or at the top level of a spec for one DAG. A spec overrides its defaults set's `executor_config`; setting both
top-level `executor_config` and `default_args.executor_config` in one spec is an error. Write the override as
Kubernetes Pod YAML. Airloom uses the installed Airflow Kubernetes provider to convert it to a `V1Pod`; Airflow
merges it with the base task pod. Use an override to add a sidecar without replacing the base pod template.
`executor_config.pod_template_file` still selects a complete template on the scheduler.

## Deploying

Install airloom, the dlt sources' packages and the providers your destinations need into the Airflow image; Dag
processors and workers must run the same image. With the official Helm chart, set the importer through the
environment:

```yaml
env:
  - name: AIRFLOW__DAG_PROCESSOR__DAG_IMPORTER_CONFIGS
    value: >-
      [{"classpath": "airloom.importer.AirloomDagImporter", "extensions": [".airloom.yaml"],
        "kwargs": {"project_file": "airloom.yaml"}}]
  - name: AIRFLOW__COSMOS__ENABLE_CACHE
    value: "False"
```

Serve the DAG repo as a git Dag bundle, and promote by moving the ref each deployment tracks:

```ini
[dag_processor]
dag_bundle_config_list = [
    {"name": "dags", "classpath": "airflow.providers.git.bundles.git.GitDagBundle",
     "kwargs": {"git_conn_id": "dags_repo", "tracking_ref": "production"}}
]
```

In the DAG repo's CI, validate every change and post the plan on the pull request (GitHub Actions):

```yaml
- uses: actions/checkout@v5
  with: {fetch-depth: 0}
- run: pip install "airloom[dlt,dbt]" -r requirements.txt
- run: airloom validate . --project-file airloom.yaml
- run: airloom plan . --base origin/${{ github.base_ref }} --project-file airloom.yaml > plan.md
- run: gh pr comment ${{ github.event.number }} --edit-last --create-if-none --body-file plan.md
  env: {GH_TOKEN: "${{ github.token }}"}
```

## Development

```bash
uv sync --all-extras            # set up the environment
uv run pytest                   # unit tests
uv run pytest tests/integration # real Airflow, dlt and dbt runs (builds a dbt virtualenv once)
uv run ruff check --fix         # lint
uv run ruff format              # format
uv run ty check                 # type check
```

Design decisions are recorded in `docs/adr/`.
