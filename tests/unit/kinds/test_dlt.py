"""`kind: dlt` builds one task per table, each with its own pipeline, secrets, settings and asset."""

from __future__ import annotations

from pathlib import Path

import pytest
from airflow.dag_processing.dagbag import DagBag

from tests._helpers import copy_bundle, load_dagbag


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


def test_secrets_are_passed_as_references(dagbag: DagBag) -> None:
    assert {t.task_id: t.source_secrets for t in dagbag.dags["dlt__demo"].tasks} == {
        table: {"api_token": {"env": "AIRLOOM_DEMO_TOKEN"}} for table in ("users", "user_details", "orders")
    }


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
