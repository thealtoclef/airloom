# Building a DAG is pure

The Dag processor and every worker build each DAG again, often many times a minute. Anything a build reads besides
bundle files makes the DAG host- or time-dependent, adds latency, and fails for reasons unrelated to the spec.
Airflow versions a DAG by the hash of its serialized form, so nondeterminism creates spurious Dag versions.

## Considered Options

- **Resolve per-deployment values at build time** from environment variables or Variables. Rejected: the DAG would
  differ per host and change without a commit.
- **Check only that a source module exists (`find_spec`)** and import it at run time. Rejected: a module that fails
  to import would load as a healthy DAG and fail when it runs.

## Decision

**Building a DAG reads only bundle files and imports the code the spec references.** It uses no network,
Variables, Connections or metadata DB, no environment variables, no clock or randomness, writes no files and starts
no subprocesses. All I/O happens in operators' `execute()`.

- Sources are imported at build time, never called: calling a dlt source resolves its config and secrets.
- `tests/test_purity.py` builds a bundle in a subprocess with a cleared environment, an audit hook for writes,
  network and subprocesses, and failing `Variable.get` / `Connection.get`, and checks that serialized DAGs and
  their hashes are identical across bundle paths and hash seeds.
- The one exception is Cosmos, which calls `shutil.which("dbt")` on every build and so reads `PATH`.

## Consequences

- The same commit gives the same serialized DAG on every host.
- Values that differ per deployment are in the bundle a deployment tracks, never in the process environment; a
  destination's location is read from its `config` alone, not from dlt's config providers.
- Source modules must import without side effects.
