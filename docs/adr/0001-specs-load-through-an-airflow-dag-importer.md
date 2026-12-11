# Specs load through an Airflow Dag importer

A common way to get config-driven DAGs is to render Python files from templates and ship the rendered files to
Airflow, or to load every config from one Python file. Either way the DAG Airflow runs is not the file a reviewer
reads, and a broken config shows up as an error in generated or shared code instead of in itself.

Airflow 3.4 ships Dag importers (AIP-85): a class configured in `[dag_processor] dag_importer_configs` that lists
DAG definitions in a bundle and turns each into DAG objects. Import errors, the Code tab and Dag versioning work
for any importer as they do for Python files.

Airflow routes a file to an importer by `Path.suffix`, which is only the last suffix. The DagBag, however, routes
each definition an importer lists by the definition's own `suffix` property.

## Considered Options

- **Render Python from templates.** Rejected: two artifacts per DAG and a render step in deployment.
- **One loader `.py` file that reads every YAML file.** Rejected: one bad config breaks or hides the others, and
  errors and the Code tab point at the loader.
- **A non-YAML extension (`.airloom`).** Rejected: editors, linters and schema tooling stop recognising the file.

## Decision

**airloom is a Dag importer, `airloom.importer.AirloomDagImporter`, for files named `*.airloom.yaml`.**

- Each spec file becomes one DAG, or one import error on that file. The Code tab shows the spec.
- The importer lists the bundle's `.yaml` files ending in `.airloom.yaml` and reports them with the suffix
  `.airloom.yaml`, so Airflow's own `YamlDagImporter` keeps every other `.yaml` file. Both importers are configured
  side by side, and airloom operators can be used from native YAML Dags.
- `dag_discovery_safe_mode` stays `True`, Airflow's default; with it off, `YamlDagImporter` also claims spec files.
- The importer takes two required kwargs, `project_file` and `environment`, set identically on the Dag processor,
  the workers and the CLI.
- airloom requires Airflow `>=3.4,<3.5` and uses only `airflow.sdk` APIs. Engines are extras, imported lazily:
  `airloom[dlt]` and `airloom[dbt]` (Cosmos).

## Consequences

- A spec file is the DAG: reviewers read what Airflow runs.
- Routing relies on the DagBag routing by the definition's suffix. Tests pin it, so an Airflow upgrade that changes
  it fails in CI.
- Workers parse specs too, so every build must be cheap and identical on every host.
- Airflow decides whether to re-parse a file by its own modification time. A change only to a shared file
  (`airloom.yaml`, `envs/`, `defaults/`, a manifest) reaches its specs with the next bundle version, which a git
  bundle creates on every commit, or the next periodic re-parse.
