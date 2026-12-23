# A defaults set holds Airflow's own `default_args`

Partially superseded by [0029](0029-a-spec-may-own-its-connections-and-task-executor-config.md): a spec can set
its own top-level `executor_config`.

Where and how a task runs is a deployment decision shared by many DAGs: the executor (Airflow 3 runs several side by
side, chosen per task), the queue and pool, priority, retries and timeouts, callbacks, and for Kubernetes the pod
(`executor_config`, with a `pod_template_file`). Airflow already names all of these as `BaseOperator` arguments and
applies shared ones through a DAG's `default_args`.

## Considered Options

- **A typed field per argument airloom chooses to support**, as before (`retries`, `retry_delay_seconds`, `pool`,
  `on_failure_callback`). Rejected: every argument a deployment needs would wait for an airloom change.
- **Per-spec task arguments.** Rejected: deployment details would repeat in every spec.
- **`KubernetesPodOperator` per task.** Rejected: every image would need an airloom entry point to run one table,
  and the task would lose the Task SDK context. A pod template under the Kubernetes executor covers the need.
- **Airflow's `default_args`, under Airflow's names, in defaults sets.** Chosen.

## Decision

**A defaults set has `default_args`: a map of `BaseOperator` argument names to values, applied as the DAG's
`default_args`.** A spec may also set `default_args`; its matching keys override the selected defaults set and the
set's other keys remain. Errors in a spec's values point at the spec.

```yaml
# airloom.yaml, under defaults.ingest
default_args:
  executor: KubernetesExecutor
  queue: ingest
  pool: ingest
  priority_weight: 2
  retries: 2
  retry_delay: 300
  execution_timeout: 3600
  on_failure_callback: alert_on_failure
  executor_config: {pod_template_file: /opt/airflow/pod_templates/ingest.yaml}
tags: [ingest]
```

- A name must be a parameter of the Task SDK's `BaseOperator`; anything else is an error at its line in the file
  that declares it.
- Arguments typed as a duration (`retry_delay`, `max_retry_delay`, `execution_timeout`) take seconds.
- Callback arguments (`on_*_callback`) take a callable alias from `airloom.yaml`, a list of aliases, or `null` to
  clear one inherited from the defaults set.
- Arguments airloom sets itself are errors: `task_id`, `owner` (from the spec), `outlets`, `inlets`, `params`,
  `dag`, `task_group`, `default_args`.
- `kind: dlt` rejects `do_xcom_push: false`, `multiple_outputs: true` and `render_template_as_native_obj: false`:
  its first task passes its groups to the mapped task through an XCom list rendered with native Jinja.
- A Kubernetes `executor_config.pod_override` is a Pod mapping validated against the Kubernetes model; unknown
  Pod fields are errors. Airflow's Kubernetes provider deserializes it into the `V1Pod` accepted by
  KubernetesExecutor. The executor, not airloom, merges it with the base pod.
- Every other value is passed as written. A `pod_template_file` is a path on the scheduler and workers, typically
  baked into the image. A bundle path would differ per host and per bundle version, so templates are not read
  from the bundle.

## Consequences

- Any task argument Airflow supports, now or later, can be set without an airloom change, under the name Airflow
  documents.
- Moving a group of DAGs to another executor or queue is one change to their defaults set, and cluster policies see
  ordinary task arguments.
- A pod override can add a sidecar without copying a deployment's base worker pod template. Only defaults that
  use an inline override need the Airflow Kubernetes provider at import time.
