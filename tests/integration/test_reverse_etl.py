"""Reverse ETL on a real metadata DB: dbt models copied out of a connection by `kind: dlt`, incrementally, with assets."""

from __future__ import annotations

import subprocess

import duckdb

from tests.integration.conftest import Deployment


def test_models_load_into_the_destination_with_their_assets(
    deployment: Deployment, transformed: subprocess.CompletedProcess[str]
) -> None:
    result = deployment.airflow("dags", "test", "reverse_etl__demo")
    assert result.returncode == 0, (result.stdout + result.stderr)[-5000:]

    tasks = "select task_id, rendered_map_index, state from task_instance where dag_id = 'reverse_etl__demo' order by 1"
    # each relation is a group of its own
    assert deployment.query_metadata(tasks) == [
        ("load", "warehouse__stg_orders", "success"),
        ("load_first", None, "success"),
    ]
    events = (
        "select distinct a.uri from asset_event e join asset a on a.id = e.asset_id"
        " where a.uri like 'duckdb://apps/%' order by 1"
    )
    assert deployment.query_metadata(events) == [("duckdb://apps/crm/customers",), ("duckdb://apps/crm/stg_orders",)]
    with duckdb.connect(str(deployment.apps), read_only=True) as apps:
        customers = apps.sql("select user_id, name, orders from crm.customers order by 1").fetchall()
        orders = apps.sql("select order_id, user_id from crm.stg_orders").fetchall()
    assert customers == [(1, "ada", 1), (2, "bob", 0)]
    assert orders == [(10, 1)]


def test_a_second_run_loads_only_new_rows(
    deployment: Deployment, transformed: subprocess.CompletedProcess[str]
) -> None:
    result = deployment.airflow("dags", "test", "reverse_etl__demo")
    assert result.returncode == 0, (result.stdout + result.stderr)[-5000:]
    with duckdb.connect(str(deployment.apps), read_only=True) as apps:
        assert apps.sql("select count(*) from crm.stg_orders").fetchall() == [(1,)]
        assert apps.sql("select count(*) from crm.customers").fetchall() == [(2,)]
