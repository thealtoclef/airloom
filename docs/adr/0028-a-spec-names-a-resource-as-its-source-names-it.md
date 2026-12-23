# A spec names a resource as its source names it

Partially superseded by [0029](0029-a-spec-may-own-its-connections-and-task-executor-config.md): a dlt source
may omit `resources` to load every resource.

A `kind: dlt` spec lists the resources it loads by name, and the names were held to airloom's identifier pattern
(`^[A-Za-z_][A-Za-z0-9_]*$`), the pattern of names airloom owns: connections, callables and defaults sets. A
resource's name is not airloom's but its source's, and dlt puts no pattern on it. A CDC source names its resource
after what identifies its replication stream: a Postgres source after its slot, a MySQL source after its binlog
reader's server id, a number. Such a spec could not be written.

A resource name reaches one place that has a rule: the pipeline of the group whose root it is, named
`<source>__<root>`. dlt checks a pipeline name when the pipeline is created, as a file name component
(`FileStorage.validate_file_name_component`: a valid file name on every platform, with no `.`, `%`, `{` or `}`).
The task ids, the DAG id and the assets carry no resource name.

## Considered Options

- **Keep the identifier pattern.** Rejected: it refuses names dlt accepts, such as a server id.
- **Accept any name and let dlt fail when the task runs.** Rejected: a name dlt refuses would surface only when the
  DAG runs, not as an import error on the spec.
- **Accept any name and check it with dlt's own pipeline name check when the DAG is built.** Chosen.

## Decision

**A spec's resources are keyed by the names their source gives them. When the DAG is built, each name is checked
with dlt's pipeline name check, and a name it refuses is an import error on the spec at that key:**

```yaml
resources:
  "123456": {}   # a MySQL binlog reader's server id; quoted, since YAML reads 123456 as a number
```

## Consequences

- Any resource name dlt accepts can be listed, with no rule of airloom's own to keep in step with dlt's.
- A name that is a YAML number, boolean or null is quoted, since a resource's name is a string.
- Every listed name is checked, since any listed resource can be the root of a group and so name a pipeline; a
  root dlt extracts without the spec listing it is checked by dlt when its pipeline is created.
