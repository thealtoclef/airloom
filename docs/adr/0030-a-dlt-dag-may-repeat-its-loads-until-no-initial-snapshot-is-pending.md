# A dlt DAG may repeat its loads until no initial snapshot is pending

dlt's replication sources can split an initial snapshot across runs, `max_snapshot_chunks_per_run` chunks at a
time, and read changes once the snapshot completes. A dlt run commits its state and load package together or not
at all, so each run is a checkpoint, but one run per DAG run makes a large snapshot take as many schedule intervals
as it has runs. A task that runs dlt in a loop would finish it in one DAG run, but a single long task has one
timeout for all runs, hides each run from the UI and loses its log structure.

## Considered Options

- **A loop inside the operator.** Rejected: one task instance for many dlt runs, one timeout for all of them, and no
  record of each run in Airflow.
- **One run per DAG run, relying on the schedule.** Kept for DAGs without a loop; too slow for a first snapshot.
- **Airflow's task loops.** Each iteration is its own task instances, with its own timeout, retries and logs, and
  the UI lists every iteration with the reason it continued.

## Decision

**A `kind: dlt` spec may set `loop: {max_iterations: N}`. Its loads then run inside an Airflow task loop that repeats
while any load of an iteration left an initial snapshot for the next run.**

- The loop body is the usual first task and mapped task. The loop's gate reads the loads' snapshot reports directly,
  so no separate snapshot-check task runs. Its trigger rule is `none_failed`, so it still runs when the mapped task
  is skipped because the source has one group.
- Inside a loop, each load reports through an XCom whether its pipeline's last run left an initial snapshot.
- The gate inherits the DAG's `default_args`; `loop.executor` and `loop.queue` can run this small task on a lighter
  executor and queue.
- `refresh` applies to the first iteration only: repeating it would restart the snapshot every iteration.
- Reaching `max_iterations` with a snapshot pending ends the DAG run successfully, with the reason on its last
  iteration: each iteration committed its progress and the next DAG run continues the snapshot. Failing it would
  raise alerts for normal progress.

## Consequences

- A DAG with a loop runs one iteration once its snapshots are complete, plus the loop's own gate task.
- `max_iterations` bounds one DAG run; each iteration's length is set by the source's chunks per run and bounded by
  the task's `execution_timeout`.
- The loop needs a dlt release with `is_initial_snapshot_pending`.
- Turning `loop` on or off renames the load tasks, which a loop's task group prefixes with `load_loop.`: their
  history stays under the old ids.
- A relation read cannot loop: it has no initial snapshot to continue.
- Each iteration emits its tables' asset events, so a DAG scheduled on them can start before the snapshot is
  complete, as with a snapshot split across DAG runs.
- The gate fails the DAG run when the snapshot check left no result, rather than pass an unknown snapshot as
  complete.
- A source's own reset argument is passed to every iteration and restarts the snapshot each time; a looped DAG
  resets with `refresh`.
