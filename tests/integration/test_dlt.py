"""
`kind: dlt` on a real metadata DB: a real dlt load into DuckDB, its assets, an asset-triggered consumer, and a loop
over an initial snapshot.
"""

from __future__ import annotations

import contextlib
import json
import subprocess

import duckdb

from tests.integration.conftest import Deployment


def test_specs_are_serialized_without_import_errors(deployment: Deployment) -> None:
    listed = json.loads(deployment.airflow("dags", "list", "-o", "json").stdout)
    assert {d["dag_id"] for d in listed} == {
        "consumer__demo_orders",
        "dbt__demo",
        "dlt__demo",
        "dlt__snapshot",
        "reverse_etl__demo",
    }
    assert deployment.query_metadata("select count(*) from import_error") == [(0,)]


def test_each_group_of_linked_resources_loads_in_its_own_task_with_an_asset_per_table(
    deployment: Deployment, loaded: subprocess.CompletedProcess[str]
) -> None:
    output = loaded.stdout + loaded.stderr
    assert "Loading resources ['users', 'user_details'] with pipeline demo__users, refresh None" in output
    tasks = "select task_id, rendered_map_index, state from task_instance where dag_id = 'dlt__demo' order by 1"
    # the first group loads first and hands the other on, a mapped task labelled by its pipeline
    assert deployment.query_metadata(tasks) == [("load", "demo__orders", "success"), ("load_first", None, "success")]
    events = (
        "select distinct a.uri from asset_event e join asset a on a.id = e.asset_id"
        " where a.uri like 'duckdb://warehouse/demo/%' order by 1"
    )
    assert deployment.query_metadata(events) == [
        ("duckdb://warehouse/demo/orders",),
        ("duckdb://warehouse/demo/user_details",),
        ("duckdb://warehouse/demo/users",),
    ]
    # each task owns a schema named after its pipeline
    with duckdb.connect(str(deployment.warehouse), read_only=True) as warehouse:
        schemas = warehouse.sql("select distinct schema_name from demo._dlt_version order by 1").fetchall()
    assert schemas == [("demo__orders",), ("demo__users",)]


def test_a_table_asset_triggers_a_dag_scheduled_on_it(
    deployment: Deployment, loaded: subprocess.CompletedProcess[str]
) -> None:
    with contextlib.suppress(subprocess.TimeoutExpired):
        deployment.airflow("scheduler", "--num-runs", "2", timeout=120)
    runs = deployment.query_metadata("select dag_id, run_type from dag_run")
    assert ("consumer__demo_orders", "asset_triggered") in runs


def test_refresh_param_reaches_dlt(deployment: Deployment, loaded: subprocess.CompletedProcess[str]) -> None:
    result = deployment.airflow("dags", "test", "dlt__demo", "--conf", json.dumps({"refresh": "drop_sources"}))
    assert result.returncode == 0, result.stdout[-3000:]
    # `dags test` runs the tasks in-process and logs to stdout
    output = result.stdout + result.stderr
    for resources, task in ((["users", "user_details"], "users"), (["orders"], "orders")):
        assert f"Loading resources {resources} with pipeline demo__{task}, refresh drop_sources" in output


def test_a_loop_repeats_the_loads_and_the_next_dag_run_continues_the_snapshot(deployment: Deployment) -> None:
    first = deployment.airflow("dags", "test", "dlt__snapshot", "2026-01-01")
    assert first.returncode == 0, first.stdout[-3000:]
    # the snapshot takes three runs: the first DAG run stops at max_iterations with it pending, and succeeds
    assert "An initial snapshot continues in the next DAG run" in first.stdout + first.stderr
    second = deployment.airflow("dags", "test", "dlt__snapshot", "2026-01-02")
    assert second.returncode == 0, second.stdout[-3000:]
    loads = (
        "select r.logical_date, count(*), min(t.state), max(t.state) from task_instance t"
        " join dag_run r on r.run_id = t.run_id and r.dag_id = t.dag_id"
        " where t.dag_id = 'dlt__snapshot' and t.task_id = 'load_loop.load_first' group by 1 order by 1"
    )
    iterations = [(count, low, high) for _, count, low, high in deployment.query_metadata(loads)]
    assert iterations == [(2, "success", "success"), (1, "success", "success")]
    runs = "select state from dag_run where dag_id = 'dlt__snapshot' order by logical_date"
    assert deployment.query_metadata(runs) == [("success",), ("success",)]
    with duckdb.connect(str(deployment.warehouse), read_only=True) as warehouse:
        ids = warehouse.sql("select id from snapshot.cdc order by 1").fetchall()
    assert ids == [(1,), (2,), (3,)]
