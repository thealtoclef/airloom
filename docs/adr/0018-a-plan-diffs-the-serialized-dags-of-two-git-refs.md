# A plan diffs the serialized DAGs of two git refs

A change to a shared file (`airloom.yaml`, a defaults set, an environment file) changes every DAG that uses it, and
a one-line spec change can add tasks, assets or retries. A reviewer reading the YAML diff cannot see that. Airflow
already has a complete, deterministic description of a DAG: its serialized form, which it hashes to version DAGs.

## Considered Options

- **Diff the YAML.** Rejected: that is the PR diff itself, and it hides what shared files do to each DAG.
- **An airloom summary format.** Rejected: a second description of a DAG that could miss what Airflow sees.
- **Diff Airflow's serialized DAGs.** Chosen.

## Decision

**`airloom plan <bundle> --base <ref> --project-file <file> --environment <env>` builds the bundle at `<ref>` and in
the working tree, and prints the difference as Markdown.**

- The base bundle is extracted with `git archive <ref>` into a temporary directory; nothing in the checkout changes.
- Both sides are imported through `AirloomDagImporter`, as `airloom validate` does.
- Each DAG is compared by `DagSerialization.to_dict`, without the fields that depend on where the bundle sits on
  disk (`fileloc`, `_processor_dags_folder`).
- The output lists added, removed and changed DAGs, with a unified diff of each changed DAG's serialized JSON, and
  the import errors of the working tree.
- The command exits non-zero when the working tree has import errors, so CI fails on a broken bundle.
- Like the rest of the CLI, it needs no secrets: building a DAG never resolves them.

## Consequences

- A PR comment shows every DAG a change touches, including through shared files, in the form Airflow stores.
- The diff is Airflow's encoding, verbose but exact; a change that alters no serialized field shows as no change,
  which is also when Airflow creates no new Dag version.
