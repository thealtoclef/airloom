# Everything that shapes a DAG is named in a bundle file

Config-driven DAG generators often let a DAG's shape depend on things a reviewer cannot see in the diff: Airflow
Variables, environment variables read at parse time, defaults filled in by helpers, and "use X if set, else Y"
branches. When two places can supply a value, the one in effect is decided at runtime, and the DAG changes without
a commit.

## Considered Options

- **Convention with fallbacks**: discover sources by scanning modules, take a value from the spec, else the
  environment, else a built-in default. Rejected: every fallback is a second source of truth.
- **References by alias or by import path.** Rejected: two ways to name the same source, resolved by trying one
  and then the other.

## Decision

**Every source, callable, defaults set and environment is named in a file in the bundle, each value has exactly one
place it can come from, and airloom adds nothing the files do not declare.**

- `airloom.yaml` holds the aliases of sources and callables (name → `module:attribute`), the defaults sets and each
  environment's values.
- A spec references sources and callables by alias only. Pipeline names derive from the alias, so they survive a
  module move.
- A spec opts into one defaults set with `defaults: <name>`. A defaults set holds what DAGs share: Airflow
  `default_args`, tags and, for dlt, `dlt_config`.
- Per-environment values live under `environments.<environment>` in `airloom.yaml` and are referenced as
  `${env.<key>}`. The environment is the importer's `environment` kwarg.
- Nothing is discovered: no entry points, module scanning or runtime heuristics. A new kind is added to the
  registry in `build.py`.
- airloom sets only the DAG and task arguments the spec and its defaults set declare, plus values a kind derives by
  fixed rules (task ids, pipeline names, outlets). It adds no tags and overrides no Airflow default such as
  `catchup`.

## Consequences

- A DAG changes only when a file in the bundle changes, and the spec plus its defaults set show everything airloom
  set.
- Specs are more verbose than a convention-driven format; defaults sets carry what DAGs share.
- A missing value is an error, never a silent default.
