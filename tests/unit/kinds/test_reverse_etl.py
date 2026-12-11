"""`kind: reverse_etl` loads dbt models found in the pinned manifest, one task per model, through the dlt operator."""

from __future__ import annotations

from pathlib import Path

import pytest
from airflow.dag_processing.dagbag import DagBag

from tests._helpers import copy_bundle, load_dagbag, rewrite

SPEC = "dags/demo/reverse_etl__demo.airloom.yaml"


def test_each_model_is_a_task_reading_its_relation(dagbag: DagBag) -> None:
    dag = dagbag.dags["reverse_etl__demo"]
    task = dag.get_task("user_orders")
    assert sorted(dag.task_ids) == ["stg_orders", "user_orders"]
    assert task.source == "airloom.sources.relation:relation_source"
    assert task.table == "customer_orders"
    assert task.pipeline_name == "reverse_etl__user_orders"
    assert task.source_kwargs == {
        "warehouse": {"type": "duckdb", "config": {"credentials": "/tmp/airloom/warehouse.duckdb"}},
        "relation": '"warehouse"."marts"."customer_orders"',
        "schema": "marts",
        "table": "customer_orders",
        "columns": ["user_id", "name", "orders"],
        "chunk_size": 1000,
    }


def test_a_task_reads_the_models_asset_and_writes_the_tables(dagbag: DagBag) -> None:
    dag = dagbag.dags["reverse_etl__demo"]
    assets = {t.task_id: ([i.uri for i in t.inlets], [o.uri for o in t.outlets]) for t in dag.tasks}
    assert assets == {
        # a table_name hint renames the loaded table, and its asset
        "user_orders": (["duckdb://warehouse/marts/customer_orders"], ["duckdb://apps/crm/customers"]),
        "stg_orders": (["duckdb://warehouse/marts/stg_orders"], ["duckdb://apps/crm/stg_orders"]),
    }


def test_a_reverse_etl_dag_is_a_dlt_load(dagbag: DagBag) -> None:
    dag = dagbag.dags["reverse_etl__demo"]
    task = dag.get_task("stg_orders")
    assert dag.params["refresh"] is None
    assert task.refresh == "{{ params.refresh }}"
    assert task.dataset_name == "crm"
    assert task.dlt_config == {"runtime.dlthub_telemetry": False}
    assert task.hints == {
        "incremental": {
            "cursor_path": "order_id",
            "last_value_func": "max",
            "row_order": "asc",
            "on_cursor_value_missing": "raise",
            "range_start": "closed",
            "range_end": "open",
        }
    }


@pytest.mark.parametrize(
    ("old", "new", "expected"),
    [
        ("  stg_orders:\n", "  nope:\n", "Model 'nope' is not in the manifest"),
        ("  stg_orders:\n", "  int_orders:\n", "Model 'int_orders' is ephemeral and builds no relation to read"),
        ("    columns: [user_id, name, orders]", "    columns: []", "models.user_orders.columns"),
        ("chunk_size: 1000", "chunk_size: 0", "chunk_size: Input should be greater than 0"),
        ("cursor_path: order_id,", "cursor_path: order_id, last_value_func: median,", "last_value_func"),
        ("manifest: dbt/manifests/demo.json", "manifest: nope.json", "Manifest 'nope.json' does not exist"),
        ("cursor_path: order_id,", "cursor_path: data.order_id,", "Cursor path 'data.order_id' must be a column name"),
    ],
)
def test_invalid_reverse_etl_spec_is_an_import_error_on_it(tmp_path: Path, old: str, new: str, expected: str) -> None:
    bundle = copy_bundle(tmp_path)
    rewrite(bundle / SPEC, old=old, new=new)

    assert expected in load_dagbag(bundle).import_errors[SPEC]


def test_an_unknown_model_points_at_its_line(tmp_path: Path) -> None:
    bundle = copy_bundle(tmp_path)
    rewrite(bundle / SPEC, old="  stg_orders:\n", new="  nope:\n")

    assert "reverse_etl__demo.airloom.yaml:21:5: Model 'nope'" in load_dagbag(bundle).import_errors[SPEC]
