# A schedule is a cron with its timezone, upstream assets, or both

Data flows through airloom's kinds as assets: dlt loads tables, dbt builds models from them, reverse ETL copies
models out. Any of these DAGs may run on a clock, when the assets it reads are updated, or on whichever comes first.
Every kind needs the same three options.

A cron string alone is evaluated in `[core] default_timezone`, a deployment setting the spec does not show, while
ingestion schedules are usually written in local business time. Airflow 3 schedules a cron string with
`CronTriggerTimetable`: a run fires at the cron time and has no data interval.

## Considered Options

- **A bare cron string**, as before. Rejected: its timezone comes from deployment config.
- **A separate field per kind** (`schedule` for dlt, `schedule_on` for dbt). Rejected: one concept, two spellings,
  and neither kind could use the other's option.
- **`CronDataIntervalTimetable`.** Rejected: data intervals matter only to sources that read them, and Airflow 3
  chose trigger semantics for cron strings.

## Decision

**Every kind has one optional `schedule` with a cron and its timezone, a list of asset URIs, or both:**

```yaml
schedule:
  cron: "0 9,13,17 * * *"
  timezone: Asia/Ho_Chi_Minh
  assets: [duckdb://local/shop/orders, duckdb://local/shop/users]
```

- `cron` and `timezone` come together; `timezone` is an IANA name. airloom builds
  `CronTriggerTimetable(cron, timezone=timezone)` and validates it as Airflow does, so Airflow's presets
  (`@daily`, `@quarterly`) are valid and an invalid cron is an error on its line.
- `assets` alone schedules on those assets; a run starts when all of them have been updated, Airflow's meaning of
  a list of assets.
- Both build `AssetOrTimeSchedule`: a run on the cron, and a run when the assets are updated.
- No `schedule` means manual and API runs only. An empty `schedule` is an error.

## Consequences

- A schedule reads the same in every deployment.
- Cron runs have no data interval. dlt sources track their position in dlt state, so this matters only to code that
  reads `data_interval_start`.
- A DAG waits on assets by URI, so a URI scheme change upstream must be matched downstream in the same commit.
