"""`kind: dlt` builds one task per table of a source, or read back out of a destination, each with its own pipeline and assets."""

from __future__ import annotations

from pathlib import Path

import pytest
from airflow.dag_processing.dagbag import DagBag

from tests._helpers import copy_bundle, load_dagbag, rewrite


def test_dlt_spec_builds_one_task_per_table_with_its_outlet(dagbag: DagBag) -> None:
    dag = dagbag.dags["dlt__demo"]
    assert {t.task_id: [o.uri for o in t.outlets] for t in dag.tasks} == {
        "users": ["duckdb://warehouse/demo/users"],
        "user_details": ["duckdb://warehouse/demo/user_details"],
        "orders": ["duckdb://warehouse/demo/orders"],
    }
    assert dag.get_task("orders").upstream_task_ids == {"users"}
    assert dag.get_task("user_details").upstream_task_ids == {"users"}
    assert {t.task_id: t.pipeline_name for t in dag.tasks} == {
        "users": "demo__users",
        "user_details": "demo__user_details",
        "orders": "demo__orders",
    }


def test_dlt_dag_has_a_refresh_param_rendered_natively(dagbag: DagBag) -> None:
    dag = dagbag.dags["dlt__demo"]
    assert dag.params["refresh"] is None
    assert dag.params.get_param("refresh").schema["enum"] == [None, "drop_sources", "drop_resources", "drop_data"]
    assert dag.render_template_as_native_obj is True
    assert {t.refresh for t in dag.tasks} == {"{{ params.refresh }}"}


def test_a_source_reads_its_secrets_under_its_connections_name(dagbag: DagBag) -> None:
    # dlt resolves them itself, as SOURCES__DEMO__<ARGUMENT>
    assert {t.source_section for t in dagbag.dags["dlt__demo"].tasks} == {"demo"}


def test_dlt_config_combines_the_spec_and_its_defaults_set(dagbag: DagBag) -> None:
    configs = [t.dlt_config for t in dagbag.dags["dlt__demo"].tasks]
    assert configs == [{"normalize.loader_file_format": "jsonl", "runtime.dlthub_telemetry": False}] * 3


@pytest.mark.parametrize(("value", "mode"), [(None, None), ("drop_data", "drop_data")])
def test_refresh_mode_is_parsed(value, mode) -> None:
    from airloom.operators.dlt import parse_refresh_mode

    assert parse_refresh_mode(value) == mode


def test_unknown_refresh_mode_fails() -> None:
    from airloom.operators.dlt import parse_refresh_mode

    with pytest.raises(ValueError, match="Refresh 'None' is not one of"):
        parse_refresh_mode("None")


def test_unimportable_source_is_an_import_error_on_the_spec(tmp_path: Path) -> None:
    bundle = copy_bundle(tmp_path)
    project_file = bundle / "airloom.yaml"
    project_file.write_text(project_file.read_text().replace("airloom_demo.sources:demo_source", "nope.module:src"))

    bag = load_dagbag(bundle)

    assert "Cannot import source 'nope.module:src'" in bag.import_errors["dags/demo/dlt__demo.airloom.yaml"]


RELATIONS_SPEC = "dags/demo/reverse_etl__demo.airloom.yaml"


def test_a_source_connection_gives_its_config_as_arguments(tmp_path: Path) -> None:
    bundle = copy_bundle(tmp_path)
    rewrite(
        bundle / "airloom.yaml",
        old="    type: airloom_demo.sources:demo_source\n",
        new="    type: airloom_demo.sources:demo_source\n    config: {base_url: https://api.example}\n",
    )

    task = load_dagbag(bundle).dags["dlt__demo"].get_task("users")

    assert task.source == "airloom_demo.sources:demo_source"
    assert task.source_kwargs == {"base_url": "https://api.example"}


@pytest.mark.parametrize(
    ("old", "new", "expected"),
    [
        (
            "    type: airloom_demo.sources:demo_source\n",
            "    type: airloom_demo.sources:demo_source\n    config: {api_token: x}\n",
            "11:28: source_kwargs keys ['api_token'] are set in both the spec and connection 'demo'",
        ),
        (
            "    type: airloom_demo.sources:demo_source\n",
            "    type: airloom_demo.alerts:on_failure\n",
            "10:9: Source 'airloom_demo.alerts:on_failure' is not a @dlt.source",
        ),
    ],
)
def test_a_source_connection_is_a_dlt_source_whose_config_the_spec_adds_to(
    tmp_path: Path, old: str, new: str, expected: str
) -> None:
    bundle = copy_bundle(tmp_path)
    rewrite(bundle / "airloom.yaml", old=old, new=new)
    rewrite(
        bundle / "dags/demo/dlt__demo.airloom.yaml",
        old="source: demo\n",
        new="source: demo\nsource_kwargs: {api_token: y}\n",
    )

    assert expected in load_dagbag(bundle).import_errors["dags/demo/dlt__demo.airloom.yaml"]


@pytest.mark.parametrize(
    ("old", "new", "expected"),
    [
        ("  users: {}", "  users: {columns: [id]}", "17:20: Columns are read from a connection's relations only"),
        ("destination: warehouse", "destination: demo", "13:14: Connection 'demo' is a dlt source"),
        ("source: demo", "source: lake", "10:9: Connection 'lake' is not declared in the project file"),
    ],
)
def test_an_invalid_source_is_an_import_error_on_the_spec(tmp_path: Path, old: str, new: str, expected: str) -> None:
    bundle = copy_bundle(tmp_path)
    rewrite(bundle / "dags/demo/dlt__demo.airloom.yaml", old=old, new=new)

    assert expected in load_dagbag(bundle).import_errors["dags/demo/dlt__demo.airloom.yaml"]


def test_a_connections_dbt_models_are_read_by_name(dagbag: DagBag) -> None:
    dag = dagbag.dags["reverse_etl__demo"]
    task = dag.get_task("user_orders")
    assert sorted(dag.task_ids) == ["stg_orders", "user_orders"]
    assert task.source == "airloom.sources.relation:relation_source"
    assert task.table == "customer_orders"
    assert task.pipeline_name == "warehouse__user_orders"
    assert task.source_kwargs == {
        "destination": {
            "name": "warehouse",
            "type": "duckdb",
            "config": {"credentials": "/tmp/airloom/warehouse.duckdb"},
        },
        "database": "warehouse",
        "schema": "marts",
        "table": "customer_orders",
        "columns": ["user_id", "name", "orders"],
        "chunk_size": 1000,
    }


def test_a_task_reads_the_relations_asset_and_writes_the_tables(dagbag: DagBag) -> None:
    dag = dagbag.dags["reverse_etl__demo"]
    assets = {t.task_id: ([i.uri for i in t.inlets], [o.uri for o in t.outlets]) for t in dag.tasks}
    assert assets == {
        # a table_name hint renames the loaded table, and its asset
        "user_orders": (["duckdb://warehouse/marts/customer_orders"], ["duckdb://apps/crm/customers"]),
        "stg_orders": (["duckdb://warehouse/marts/stg_orders"], ["duckdb://apps/crm/stg_orders"]),
    }


def test_reading_relations_is_a_dlt_load_like_any_other(dagbag: DagBag) -> None:
    dag = dagbag.dags["reverse_etl__demo"]
    task = dag.get_task("stg_orders")
    assert dag.params["refresh"] is None
    assert task.refresh == "{{ params.refresh }}"
    assert task.dataset_name == "crm"
    assert task.dlt_config == {"runtime.dlthub_telemetry": False}
    # unset incremental arguments are left out, so dlt applies its own defaults
    assert task.hints == {"incremental": {"cursor_path": "order_id", "row_order": "asc"}}


def test_a_datasets_tables_are_read_by_name(tmp_path: Path) -> None:
    bundle = copy_bundle(tmp_path)
    rewrite(bundle / RELATIONS_SPEC, old="  manifest: dbt/manifests/demo.json", new="  dataset: marts")
    rewrite(bundle / RELATIONS_SPEC, old="  user_orders:\n", new="  customer_orders:\n")

    task = load_dagbag(bundle).dags["reverse_etl__demo"].get_task("customer_orders")

    assert {k: task.source_kwargs[k] for k in ("database", "schema", "table")} == {
        "database": None,
        "schema": "marts",
        "table": "customer_orders",
    }
    assert [i.uri for i in task.inlets] == ["duckdb://warehouse/marts/customer_orders"]


@pytest.mark.parametrize(
    ("old", "new", "expected"),
    [
        ("  stg_orders:\n", "  nope:\n", "22:5: Model 'nope' is not in the manifest"),
        ("  stg_orders:\n", "  int_orders:\n", "Model 'int_orders' is ephemeral and builds no relation to read"),
        ("    columns: [user_id, name, orders]", "    columns: []", "tables.user_orders.columns"),
        ("  chunk_size: 1000", "  chunk_size: 0", "8:15: source_kwargs.chunk_size: Input should be greater than 0"),
        ("  chunk_size: 1000", "  chunk_sise: 1000", "8:15: source_kwargs.chunk_sise: Extra inputs are not permitted"),
        ("cursor_path: order_id,", "cursor_path: order_id, last_value_func: median,", "last_value_func"),
        ("  manifest: dbt/manifests/demo.json", "  manifest: nope.json", "7:13: Manifest 'nope.json' does not exist"),
        ("cursor_path: order_id,", "cursor_path: data.order_id,", "Cursor path 'data.order_id' must be a column name"),
        (
            "  manifest: dbt/manifests/demo.json",
            "  manifest: dbt/manifests/demo.json\n  dataset: marts",
            "7:3: A connection read for its relations names them by a manifest or a dataset, one of the two",
        ),
    ],
)
def test_an_invalid_relations_read_is_an_import_error_on_it(tmp_path: Path, old: str, new: str, expected: str) -> None:
    bundle = copy_bundle(tmp_path)
    rewrite(bundle / RELATIONS_SPEC, old=old, new=new)

    assert expected in load_dagbag(bundle).import_errors[RELATIONS_SPEC]


def test_a_connection_read_for_relations_must_hold_them(tmp_path: Path) -> None:
    bundle = copy_bundle(tmp_path)
    rewrite(
        bundle / "airloom.yaml",
        old="  warehouse:\n    type: duckdb\n    config: {credentials: /tmp/airloom/warehouse.duckdb}",
        new="  warehouse:\n    type: filesystem\n    config: {bucket_url: gs://lake}",
    )

    assert (
        "5:9: Connection 'warehouse' is a filesystem destination, which holds no relations"
        in (load_dagbag(bundle).import_errors[RELATIONS_SPEC])
    )
