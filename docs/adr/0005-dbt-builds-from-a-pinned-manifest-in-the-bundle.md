# dbt builds from a pinned manifest in the bundle

Cosmos can render a dbt project by running `dbt ls` at parse time, by parsing the project, or from a compiled
`manifest.json`. Running dbt or reading a project checkout during a build breaks purity and is slow.

At build time Cosmos 1.16 also checks that `profiles.yml` exists, needs `ExecutionConfig.dbt_project_path` in
manifest mode (it stats files under it), and calls `shutil.which("dbt")`.

## Considered Options

- **`LoadMode.DBT_LS`.** Rejected: runs dbt as a subprocess on every parse.
- **`LoadMode.DBT_PROJECT`.** Rejected: needs the dbt project checked out where DAGs are parsed, and parses it on
  every build.

## Decision

**A `kind: dbt` spec builds a Cosmos `DbtTaskGroup` with `LoadMode.DBT_MANIFEST` from a manifest pinned in the
bundle.** Cosmos renders one task per model and per test.

- The spec names every input: `manifest` and `profiles_yml` (both in the bundle; profiles use `env_var()`
  placeholders), `profile`, `target`, `project_dir` (the project's path on the worker image) and
  `dbt_executable`.
- `schedule_on` lists the asset URIs the DAG waits for.
- Cosmos is imported lazily; without `airloom[dbt]` the spec fails with an import error naming the extra.
- Tasks run with `ExecutionMode.LOCAL`.

## Consequences

- A dbt DAG changes only when a new manifest is committed.
- The manifest in the bundle and the project on the worker image must match; promoting a manifest is a commit.
- The build reads `PATH`, the one exception to pure builds.
