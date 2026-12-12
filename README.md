# airloom

airloom is an Airflow Dag importer. Each `*.airloom.yaml` file in a Dag bundle becomes one DAG, built from native
dlt, Cosmos and Airflow 3 features: per-table assets, Task SDK operators, Dag versioning. A broken spec is an
import error on that file, and the Code tab shows the YAML you wrote.

## What it is

- **Specs, not templates**: a spec says what should exist (tables, schedule, destination, owner). Airflow loads it
  directly; nothing is rendered or synced.
- **Explicit**: every source, callable, defaults set and environment is named in a file. No discovery, no
  fallbacks, no values read from Variables or the environment while building a DAG.
- **Deterministic**: the same commit gives the same serialized DAG on every host, so Dag versions change only on
  real changes.
- **Asset-aware**: every table a DAG writes is an asset (a dlt table, a dbt model), and any DAG can run on a cron, on
  the assets it reads, or both.

| Kind  | Builds |
|-------|--------|
| `dlt` | one `DltResourceOperator` task per table, each with its own dlt pipeline, schema and asset |
| `dbt` | a Cosmos `DbtTaskGroup` from a manifest pinned in the bundle, each model, seed and snapshot an asset |
| `reverse_etl` | one `DltResourceOperator` task per dbt model, read through the warehouse's dlt destination into any dlt destination |

## Quickstart

```bash
pip install "airloom[dlt,dbt]"
```

`airloom[dlt]` installs dlt from PyPI with pyarrow (`dlt[parquet]`). To run a dlt fork that ships the same `dlt`
package, install `airloom[dbt]`, the fork and pyarrow instead.

Register the importer next to Airflow's YAML importer, on the Dag processor, the workers and the CLI:

```ini
[dag_processor]
dag_importer_configs = [
    {"classpath": "airloom.importer.AirloomDagImporter", "extensions": [".airloom.yaml"],
     "kwargs": {"project_file": "airloom.yaml", "environment": "production"}},
    {"classpath": "airflow.sdk.importers.yaml_importer.YamlDagImporter"}
]

[cosmos]
enable_cache = False
```

Keep `dag_discovery_safe_mode = True` (the default), otherwise the YAML importer also claims spec files.

## A Dag bundle

```
airloom.yaml                 # aliases, defaults sets and each environment's values
dags/<domain>/*.airloom.yaml # specs
dbt/manifests/*.json         # pinned dbt manifests
dbt/profiles.yml
```

```yaml
# airloom.yaml
sources:                       # aliases: specs name a source or callable by alias, its path is written once
  shop: my_sources.shop:shop_source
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

environments:                  # values a spec reads as ${env.<key>}; the importer is bound to one environment
  production:
    warehouse:                 # any dlt destination, with its factory arguments
      type: bigquery
      config: {project_id: my-project, location: EU}
      staging: {type: filesystem, config: {bucket_url: gs://my-bucket/dlt}}
      asset_uri: bigquery://my-project/{dataset}/{table}
    crm:
      type: postgres
      config: {credentials: postgresql://loader@crm-db:5432/crm}
      asset_uri: postgres://crm-db:5432/crm/{dataset}/{table}
  stage:
    warehouse:
      type: bigquery
      config: {project_id: my-project-stage, location: EU}
      staging: {type: filesystem, config: {bucket_url: gs://my-bucket-stage/dlt}}
      asset_uri: bigquery://my-project-stage/{dataset}/{table}
    crm:
      type: postgres
      config: {credentials: postgresql://loader@crm-db-stage:5432/crm}
      asset_uri: postgres://crm-db-stage:5432/crm/{dataset}/{table}
```

```yaml
# dags/shop/dlt__shop.airloom.yaml
kind: dlt
dag_id: dlt__shop
owner: data-platform
defaults: ingest
schedule:
  cron: "0 2 * * *"
  timezone: Europe/Berlin
source: shop
source_kwargs:
  store: main
source_secrets:                # resolved on the worker when the task runs
  api_token: {env: SHOP_API_TOKEN}
destination: ${env.warehouse}   # its staging comes with it
dataset: shop
tables:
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
asset_uri: ${env.warehouse.asset_uri} # one asset per model, from the manifest's schema and alias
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
kind: reverse_etl
dag_id: reverse_etl__crm
owner: growth
manifest: dbt/manifests/shop.json
warehouse: ${env.warehouse}    # read through dlt's own client for the warehouse
destination: ${env.crm}
dataset: crm
schedule:
  assets: [bigquery://my-project/marts/customers]
models:                        # dbt model names; each reads its relation from the manifest
  customers:
    columns: [customer_id, email, lifetime_value, updated_at]
    hints:
      primary_key: [customer_id]
      write_disposition: merge
      incremental: {cursor_path: updated_at}   # pushed down as a WHERE, state kept by dlt
```

The airloom operators also work in native Airflow YAML Dags:

```yaml
$schema: https://airflow.apache.org/schemas/dag/2026-10-30.json
dag_id: shop_orders
tasks:
  - id: orders
    uses: airloom.operators.dlt.DltResourceOperator
    with:
      source: my_sources.shop:shop_source
      table: orders
      pipeline_name: shop__orders
      destination:
        type: duckdb
        config: {credentials: /data/warehouse.duckdb}
        asset_uri: duckdb://warehouse/{dataset}/{table}
      dataset_name: shop
```

Every dlt and reverse ETL DAG has a `refresh` param (`drop_sources`, `drop_resources`, `drop_data`) to reset its
pipelines for one run, and every dbt DAG a `full_refresh` param that passes `--full-refresh` to dbt.

## CLI

```bash
airloom validate path/to/bundle --project-file airloom.yaml --environment production
airloom plan path/to/bundle --base origin/main --project-file airloom.yaml --environment production
airloom schema schemas/       # JSON Schemas for editors: airloom, defaults sets, specs
```

`validate` imports every spec through the same importer the Dag processor runs, prints each error as
`file:line:column: message`, and exits non-zero on any error. `plan` builds the bundle at a git ref and in the
working tree and prints, as Markdown for a PR comment, every DAG that changes, including through shared files, as a
diff of Airflow's serialized DAG. Neither needs secrets.

## Deploying

Install airloom, the sources' packages and the providers your destinations need into the Airflow image; Dag
processors and workers must run the same image. With the official Helm chart, set the importer through the
environment, one value per deployment:

```yaml
env:
  - name: AIRFLOW__DAG_PROCESSOR__DAG_IMPORTER_CONFIGS
    value: >-
      [{"classpath": "airloom.importer.AirloomDagImporter", "extensions": [".airloom.yaml"],
        "kwargs": {"project_file": "airloom.yaml", "environment": "production"}},
       {"classpath": "airflow.sdk.importers.yaml_importer.YamlDagImporter"}]
  - name: AIRFLOW__COSMOS__ENABLE_CACHE
    value: "False"
```

Serve the DAG repo as a git Dag bundle, and promote between environments by moving the ref each deployment tracks:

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
- run: airloom validate . --project-file airloom.yaml --environment production
- run: airloom plan . --base origin/${{ github.base_ref }} --project-file airloom.yaml --environment production > plan.md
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
