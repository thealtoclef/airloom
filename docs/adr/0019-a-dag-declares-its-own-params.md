# A DAG declares its own params

A run of a DAG sometimes needs an input chosen at trigger time: a look-back window passed to dbt as a var, a cutoff
date, a switch read by a templated argument. Airflow models these as DAG params: a default, a JSON Schema, a
description, all shown in the trigger form and validated before the run starts. Templated arguments read them as
`{{ params.<name> }}`.

Each kind also has params of its own that airloom wires into its tasks (`refresh` for dlt loads, `full_refresh`
for dbt).

## Considered Options

- **Only the params a kind defines.** Rejected: any other trigger-time input would need an airloom change.
- **Airflow Variables read by templates.** Rejected: a Variable is global and mutable state outside the bundle, and
  is not recorded on the run.
- **Airflow's `Param`, declared in the spec.** Chosen.

## Decision

**Every kind has an optional `params` map from a param name to the arguments of Airflow's `Param`: `default`,
`description` and JSON Schema keywords:**

```yaml
params:
  lookback_days:
    default: 2
    type: integer
    minimum: 0
    description: Days of history to rebuild
```

- Each entry becomes an Airflow `Param`. An entry without `default` must be given at trigger time, which only a
  DAG without a `schedule` allows; a default must match its schema.
- A name a kind sets itself (`refresh`, `full_refresh`) is an error.
- A kind whose operators take typed arguments (`kind: dlt`, `kind: reverse_etl`) builds its DAG with
  `render_template_as_native_obj=True`, so a param keeps its JSON type when a template passes it on. `kind: dbt`
  renders templates as strings: Cosmos and Kubernetes take environment values and dbt flags as strings, and dbt
  vars are rendered into the command line either way.

## Consequences

- Trigger-time inputs are part of the spec, reviewed in the plan diff, validated by Airflow, and recorded on each
  run.
- In a natively rendered DAG, a templated argument that renders to a string that looks like a Python literal
  (`"42"`, `"[1]"`) reaches the operator as that literal.
