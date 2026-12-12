# An error points at the line and column of the value at fault

An import error names the file at fault, and validation errors name the field path (`tables.orders.hints.primary_key`).
In a long spec, or in a shared defaults set, the author still has to search for it. Editors, CI annotations and the
Airflow UI all understand `file:line:column`.

## Considered Options

- **Field paths only**, as before. Rejected: the path must be matched to the YAML by hand.
- **A YAML loader that attaches positions to every value.** Rejected: the positions would travel through env
  resolution and validation into the spec models, which should hold plain data.
- **Errors carry the key path; positions are looked up when the error is reported.** Chosen.

## Decision

**`AirloomError` carries, for each problem, the key path of the value at fault. When the importer reports the
error, it reads the file's YAML node tree and prints `file:line:column: message` for each problem.**

- A pydantic validation error becomes one problem per pydantic error, each at its own location.
- Builders name the key they reject (`schedule.timezone`, `bootstrap`, `default_args.queue`).
- A missing key is reported at the mapping that should contain it.
- A destination that cannot be located is reported at its entry in `airloom.yaml`.
- A key repeated in one YAML mapping is an error at the repeated key, as Airflow's own YAML Dags treat it, rather
  than the last value winning; merge keys (`<<`) may still be overridden.
- A problem about a whole file (unreadable, invalid YAML, which carries the parser's own position) keeps the
  `file: message` form.

## Consequences

- Import errors in the UI and in CI point at the exact line.
- Positions are computed only when an error is reported; a valid build never reads YAML twice.
