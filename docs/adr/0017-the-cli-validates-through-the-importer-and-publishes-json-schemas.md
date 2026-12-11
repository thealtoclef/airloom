# The CLI validates through the importer and publishes JSON Schemas

Authors and CI need to know a bundle loads before it reaches Airflow, and editors need a schema to complete and
check spec files as they are written.

## Considered Options

- **Run `airflow dags list-import-errors` in CI.** Rejected: it needs an Airflow deployment's config and metadata
  database, and it reports every importer's files, not the bundle's specs per environment.
- **A separate validator with its own rules.** Rejected: it would drift from what the Dag processor does.
- **A CLI that runs `AirloomDagImporter` itself.** Chosen.

## Decision

**`airloom` is a Typer CLI installed as a console script:**

- `airloom validate <bundle> --project-file airloom.yaml --environment <env>` lists the bundle's specs and imports
  each through `AirloomDagImporter` with the given kwargs, the same code path the Dag processor runs. It prints every
  import error with its file, line and column, and exits non-zero if there is any. CI runs it once per environment.
- `airloom schema <directory>` writes the JSON Schema of the project file (`airloom.schema.json`), defaults sets
  (`defaults.schema.json`) and specs (`spec.schema.json`, all kinds, selected by `kind`), generated from the pydantic
  models, for editors such as the YAML language server.

Typer joins Airflow and pydantic as a core dependency: the CLI is needed wherever airloom is installed.

## Consequences

- `validate` passing means the Dag processor will import the specs, since it is the same importer code.
- The schemas cannot drift from validation; they are generated from the same models.
- `${env.<key>}` references are strings to an editor, so the schema checks a spec's shape, not its resolved values.
