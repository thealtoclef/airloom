# dlt settings are a map of dlt's own config keys

Production dlt runs tune settings that belong neither to the source nor to the destination: HTTP retries and
timeouts (`runtime.request_max_attempts`, `runtime.request_timeout`), telemetry (`runtime.dlthub_telemetry`), the
log level, the loader file format (`normalize.loader_file_format`), destination options
(`destination.bigquery.autodetect_schema`). dlt reads all of them through its config providers, and
`dlt.config.values({...})` supplies them for the duration of a block.

dlt has hundreds of such keys and adds more each release.

## Considered Options

- **Typed fields for the keys in use today.** Rejected: every new dlt setting would need an airloom release.
- **Environment variables on the worker** (`RUNTIME__REQUEST_TIMEOUT`). Rejected: invisible in the bundle, and
  they apply to every pipeline on the worker.
- **`.dlt/config.toml` in the DAGs folder.** Rejected: a second configuration file, read implicitly.
- **Process-wide `dlt.config[key] = value`.** Rejected: it outlives the run.

## Decision

**A defaults set and a `kind: dlt` spec may each have `dlt_config`, a map from dlt's dotted config key to a scalar
value.** `DltResourceOperator` applies the combined map, with its own run settings, through `dlt.config.values`
around creating and running the pipeline.

- A key in both the defaults set and the spec is set by the spec; the defaults set keeps its other keys.
- A key the operator sets itself (`data_writer.buffer_max_items`, `load.raise_on_failed_jobs`,
  `destination.truncate_tables_on_staging_destination_before_load`) is an error.
- `kind: dbt` rejects a defaults set that has `dlt_config`.
- Values are config, never secrets.

## Consequences

- Any dlt setting can be used the day dlt ships it, under the name dlt documents.
- airloom does not check key names against dlt; a misspelled key is ignored by dlt.
