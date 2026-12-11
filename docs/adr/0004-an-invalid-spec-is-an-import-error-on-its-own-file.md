# An invalid spec is an import error on its own file

A Dag importer must not raise: one exception would stop the Dag processor from loading the other files. The
Airflow UI shows import errors per file, so an error is only actionable if it lands on the file at fault.

## Considered Options

- **Let exceptions propagate.** Rejected: one broken spec would hide every other DAG in the bundle.
- **Log and skip invalid specs.** Rejected: the DAG would silently disappear.

## Decision

**Invalid input raises `AirloomError(path=..., message=...)` naming the file at fault, and the importer turns it
into a `DagImportError` on the spec being imported.**

- The error type is `import` when the spec is at fault and `project` when a shared file (`airloom.yaml`, a defaults
  set, an environment file) is.
- Any other exception is reported as an `import` error with its stack trace; the importer never raises.
- Spec models are strict pydantic models (`extra="forbid"`, frozen): an unknown or misspelled key is an error.

## Consequences

- A broken spec breaks only its own DAG; a broken shared file breaks the specs that use it, each naming the file.
