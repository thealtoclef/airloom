"""`kind: dbt` on a real metadata DB: Cosmos runs dbt on the tables dlt loaded, and each relation emits its asset."""

from __future__ import annotations

import json
import subprocess

import duckdb

from tests.integration.conftest import Deployment


def test_models_build_on_loaded_tables_and_emit_their_assets(
    deployment: Deployment, transformed: subprocess.CompletedProcess[str]
) -> None:
    tasks = "select task_id, state from task_instance where dag_id = 'dbt__demo' order by 1"
    assert deployment.query_metadata(tasks) == [
        ("demo.int_orders_run", "success"),
        ("demo.order_statuses_seed", "success"),
        ("demo.stg_orders_run", "success"),
        ("demo.stg_users_run", "success"),
        ("demo.user_orders.run", "success"),
        ("demo.user_orders.test", "success"),
    ]
    events = (
        "select distinct a.uri from asset_event e join asset a on a.id = e.asset_id"
        " where a.uri like 'duckdb://warehouse/marts/%' order by 1"
    )
    assert deployment.query_metadata(events) == [
        ("duckdb://warehouse/marts/customer_orders",),
        ("duckdb://warehouse/marts/order_statuses",),
        ("duckdb://warehouse/marts/stg_orders",),
        ("duckdb://warehouse/marts/stg_users",),
    ]
    with duckdb.connect(str(deployment.warehouse), read_only=True) as warehouse:
        rows = warehouse.sql("select user_id, name, orders from marts.customer_orders order by 1").fetchall()
        statuses = warehouse.sql("select status, label from marts.order_statuses order by 1").fetchall()
    assert rows == [(1, "ada", 1), (2, "bob", 0)]
    assert statuses == [("new", "New"), ("shipped", "Shipped")]


def test_full_refresh_param_reaches_dbt(deployment: Deployment, transformed: subprocess.CompletedProcess[str]) -> None:
    result = deployment.airflow("dags", "test", "dbt__demo", "--conf", json.dumps({"full_refresh": True}), timeout=600)
    assert result.returncode == 0, (result.stdout + result.stderr)[-5000:]
    assert "--full-refresh" in result.stdout + result.stderr
