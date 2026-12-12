# dbt execution is Cosmos's own configuration

Where a dbt task runs is a deployment decision: in the worker process, in a virtualenv, in a Kubernetes pod with a
dbt image, in a container service. Cosmos names each as an `ExecutionMode` and takes the settings of the chosen
operator class (image, namespace, pod template, environment, global dbt flags) as `operator_args`, passed to every
task it renders. Which part of a project a DAG runs and how tests are placed are Cosmos's `RenderConfig`
(`select`, `exclude`, `test_behavior`) and `ExecutionConfig` (`test_indirect_selection`); dbt vars are
`ProjectConfig.dbt_vars`; a test warning goes to `on_warning_callback`.

A full refresh is, like a dlt refresh, a one-off decision for one run.

## Considered Options

- **Local execution only.** Rejected: production dbt commonly runs in its own image, isolated from Airflow's
  dependencies.
- **A typed field per Cosmos setting airloom supports.** Rejected: each execution mode has its own operator
  arguments; typing them would mean airloom code per mode.
- **Cosmos's names, in specs and defaults sets.** Chosen.

## Decision

**A `kind: dbt` spec takes Cosmos's settings under Cosmos's names, and a defaults set may hold the execution part,
shared by many DAGs:**

```yaml
# airloom.yaml, under defaults.transform
default_args: {executor: CeleryExecutor, queue: dbt, retries: 1}
cosmos:
  execution_mode: kubernetes
  operator_args:
    image: registry.example.com/dbt:1.4.0
    namespace: dbt
    pod_template_file: /opt/airflow/pod_templates/dbt.yaml
    get_logs: true
    dbt_cmd_global_flags: [--cache-selected-only]
```

```yaml
# dags/shop/dbt__shop.airloom.yaml
kind: dbt
defaults: transform
select: [path:models/marts]
test_behavior: after_each
dbt_vars: {lookback_days: "{{ params.lookback_days }}"}
on_warning_callback: alert_on_dbt_warning
```

- `execution_mode` is a Cosmos `ExecutionMode` value; `test_behavior` a `TestBehavior` value;
  `test_indirect_selection` a `TestIndirectSelection` value. Unset values keep Cosmos's defaults.
- `execution_mode` and each `operator_args` key may be set in the spec or in its defaults set, not both.
- `operator_args` keys airloom sets are errors: `full_refresh`, `emit_datasets`, `vars` (use `dbt_vars`), and the
  task arguments airloom derives (`task_id`, `owner`, `outlets`, `inlets`, `params`, `dag`, `task_group`).
- An `operator_args` key that no task class Cosmos renders takes in its constructor, or in a base class's, is an
  error: Cosmos passes `operator_args` to every task and drops what a class does not accept, so a misspelt key
  would otherwise be ignored.
- `on_warning_callback` is a callable alias from `airloom.yaml`.
- Every `kind: dbt` DAG has a boolean param `full_refresh`, default `false`, passed to every Cosmos task as
  `full_refresh`, which dbt `run`, `seed` and `build` turn into `--full-refresh`.
- A defaults set with a section the kind does not use (`dlt_config` for dbt, `cosmos` for dlt) is an error.

## Consequences

- Any execution mode Cosmos supports, with any of its operator arguments, works without an airloom change;
  Kubernetes needs the `cncf.kubernetes` provider installed, as Cosmos requires.
- Pod details that are not plain values (volumes, sidecars, security contexts, secrets as environment) live in the
  pod template file, which is a path in the Airflow image.
- An unknown `operator_args` key fails the build on the file that sets it, the spec or its defaults set. A key
  that only some of the rendered task classes take (a test-only flag) is accepted and reaches only those tasks.
