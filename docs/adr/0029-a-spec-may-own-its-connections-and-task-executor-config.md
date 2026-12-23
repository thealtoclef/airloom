# A spec may own its connections and task pod configuration

A bundle with one source per DAG had to put every source connection in `airloom.yaml`, and a deployment with a
different auth proxy per DAG had to duplicate a whole defaults set for each DAG. A dlt source can also name its
resources after replication identifiers (a server id or a slot name), forcing every spec that loads one resource to
repeat that generated name only to select it.

## Decision

- **A spec may declare `connections` used only by that DAG**, with the same `type`, `config` and `staging` fields as
  the project file. Shared connections stay in `airloom.yaml`. A local connection cannot shadow a shared connection;
  its name is still the dlt config section, and its destination location is derived from it.
- **A spec can set its own top-level `executor_config`**, passed to Airflow as the task `default_args` value for that
  DAG. It uses Airflow's own shape; `pod_override` is converted from Kubernetes Pod YAML with Airflow's
  `PodGenerator`, just as it is under a defaults set. It overrides a defaults set's `executor_config`; both
  top-level `executor_config` and `default_args.executor_config` in one spec is an error.
- **A `kind: dlt` spec whose source is a dlt source may omit `resources`.** dlt then selects all of the source's
  resources, so a CDC source's generated resource names need not be repeated. A mapping of resource names still
  selects a subset and carries hints/adapters; a relation read from a destination connection still requires one
  resource per relation.

## Consequences

- Shared systems and defaults remain in `airloom.yaml`; a connection or sidecar needed by one DAG lives next to it.
- Local connections are resolved in the spec's scope and errors point at the spec; shared name collisions are errors.
- A local source namespaces its pipelines by the DAG ID, so specs can reuse a local connection name without sharing
  dlt state; shared sources keep `<source>__<root>` pipeline names. An explicit `resources: null` or empty mapping
  is an error; only omission selects every resource.
- `DltLoadOperator` takes `resource_group=None` for all resources; an explicit empty mapping remains invalid.
- Existing specs and explicit resource mappings keep their behavior and pipeline names.
